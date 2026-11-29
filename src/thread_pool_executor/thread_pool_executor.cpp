//
// Created by Shagu on 13.10.2026.
//

#include <async/thread_pool_executor/thread_pool_executor.hpp>
#include <async/try.hpp>

#include <xmmintrin.h>

namespace shuttle::async {
    Status WorkerContext::WorkerExecutor::execute(
        std::coroutine_handle<> coro) noexcept {
        workerContext->m_serviceQueueSize.fetch_add(1, std::memory_order_relaxed);
        if (!workerContext->m_serviceQueue.try_enqueue(
            detail::makeCoroutineWorkItem(coro))) {
            workerContext->m_serviceQueueSize.fetch_sub(1, std::memory_order_relaxed);
            return std::unexpected(Error::queue_enqueue_failed);
        }
        wakeUpWorker();
        return {};
    }

    bool WorkerContext::WorkerExecutor::createJoinToken(ScopedJoinToken &storage) noexcept {
        storage.emplace<WorkerJoinToken>(*this);
        return true;
    }

    void WorkerContext::WorkerExecutor::WorkerJoinToken::wait() noexcept {
        // Крутим кооперативный цикл этого воркера (выполняем другие задачи,
        // паркуемся на m_notifier если очереди пусты), пока последний ребёнок
        // не вызовет wake()!
        while (!m_woken.load(std::memory_order_acquire)) {
            m_exec.threadPoolExecutor->runWorkerLoop(m_exec.workerContext, [this]() noexcept {
                return m_woken.load(std::memory_order_acquire);
            });
        }
    }

    void WorkerContext::WorkerExecutor::WorkerJoinToken::wake() noexcept {
        m_woken.store(true, std::memory_order_release);
        m_exec.wakeUpWorker(); // Будим воркер через m_notifier, если он уснул!
    }

    void WorkerContext::WorkerExecutor::wakeUpWorker() const noexcept {
        if (workerContext && threadPoolExecutor) [[likely]] {
            threadPoolExecutor->m_notifier.notify_all();
        }
    }

        [[nodiscard]] Result<MiUniquePtr<ThreadPoolExecutor>> ThreadPoolExecutor::create(
        size_t numWorkers,
        WorkerCrashCallback&& crushCallback) noexcept
    {
        if (numWorkers == 0) {
            return std::unexpected(Error::invalid_worker_count);
        }

        // 1. Declare transient containers on the factory stack frame.
        std::optional<moodycamel::ConcurrentQueue<detail::CoroutineWorkItem>> localQueueOpt;
        std::optional<std::vector<WorkerContext, MiAllocator<WorkerContext>>> localContextsOpt;
        std::vector<std::jthread, MiAllocator<std::jthread>> localThreads;

        // 2. EXCEPTION SAFETY BLOCK
        try {
            localQueueOpt.emplace();
            localThreads.reserve(numWorkers);
            localContextsOpt.emplace(numWorkers);
        }
        catch (...) {
            return std::unexpected(Error::allocation_failure);
        }

        auto& localContexts = *localContextsOpt;
        auto& localQueue = *localQueueOpt;

        // Configure IDs and reset error atomics within the pre-allocated monolithic memory block.
        for (size_t i = 0; i < numWorkers; ++i) {
            localContexts[i].m_id = i;
        }

        // 3. Assemble the executor wrapper object.
        // Ownership of the containers is permanently moved into the smart pointer fields.
        auto executor = mi_make_unique_nothrow<ThreadPoolExecutor>(
            numWorkers,
            std::move(localThreads),
            std::move(localContexts),
            std::move(localQueue),
            std::move(crushCallback)
        );

        if (!executor) [[unlikely]] {
            return std::unexpected(Error::allocation_failure);
        }

        // 4. POOL INITIALIZATION (The critical startup phase)
        // Now that the executor is fully assembled and allocated in the heap via mi_make_unique_nothrow,
        // its memory address is GUARANTEED TO BE STABLE. The pointer returned by executor.get() will never change!
        // We can safely invoke init(), ensuring that the OS threads receive a permanent, valid 'this' address.
        auto initResult = executor->init();
        if (!initResult) [[unlikely]] {
            return std::unexpected(initResult.error());
        }

        // 5. SUCCESS: Return a live, running, robust thread pool instance!
        return std::move(executor);
    }


    ThreadPoolExecutor::~ThreadPoolExecutor() {
        m_stopping.store(true, std::memory_order_release);
        m_notifier.notify_all();
        m_threads.clear();
    }

    Status ThreadPoolExecutor::execute(
        std::coroutine_handle<> coro) noexcept {
        // 1. STRICT INPUT BARRIER
        if (!coro) [[unlikely]] {
            return std::unexpected(Error::invalid_coroutine_handle);
        }

        // A hard barrier during pool Shutdown: no new tasks are accepted.
        // This causes the call to bounce back to the Yield or launch context, allowing coroutines to cleanly release RAII resources.
        if (m_stopping.load(std::memory_order_acquire)) [[unlikely]] {
            return std::unexpected(Error::executor_stopped);
        }

        // 2. DETERMINE THE CALL CONTEXT
        // Extract the TLS pointer of the current physical OS thread
        WorkerContext* currentCtx = m_currentWorker;

        if (currentCtx != nullptr) {
            // =================================================================
            // FAST-PATH (Internal Pool Call): A coroutine spawns a coroutine.
            // =================================================================
            // Push the task DIRECTLY into the local Chase-Lev deque without any locking overhead
            const auto item = detail::makeCoroutineWorkItem(coro);
            if (!currentCtx->m_queue.try_push(item)) [[unlikely]] {

                // LOCAL BUFFER OVERFLOW (>1024 tasks):
                // Instead of crashing, we gracefully offload the excess tasks into the global incoming queue.
                // Use our void-group macro, which returns an error if the system runs out of memory!
                ASYNC_TRY_VOID(enqueueIncoming(coro));
                return {};
            }

            notifyWorkAvailable();
        }
        else {
            // =================================================================
            // SLOW-PATH (External Thread Call): Invoked from main(), network I/O, or OS callback.
            // =================================================================
            // Safely and reliably enqueue the root task into the global lock-free buffer
            ASYNC_TRY_VOID(enqueueIncoming(coro));
        }

        return {};
    }

    // =================================================================
    // HELPER METHOD FOR INTERACTIONS WITH THE GLOBAL TASK STORAGE
    // =================================================================
    Status ThreadPoolExecutor::enqueueIncoming(
        std::coroutine_handle<> handle) noexcept {
        m_incomingCount.fetch_add(1, std::memory_order_release);

        // moodycamel will request new memory pages from the OS if the existing ones are full.
        // If the operating system is completely out of memory, the method will return false.
        if (!m_incomingQueue.enqueue(detail::makeCoroutineWorkItem(handle))) [[unlikely]] {
            m_incomingCount.fetch_sub(1, std::memory_order_relaxed);
            // The only legitimate technical internal error of the worker/pool:
            return std::unexpected(Error::queue_enqueue_failed);
        }

        // Wake up a single pool worker to process the task from the global storage
        notifyWorkAvailable();
        return {};
    }


    void ThreadPoolExecutor::notifyWorkAvailable() noexcept {
        if (m_sleepingWorkerCount.load(std::memory_order_acquire) != 0) {
            m_notifier.notify_one();
        }
    }

    Status ThreadPoolExecutor::init() noexcept {
        if (!m_threads.empty()) [[unlikely]] {
            return {};
        }

        for (size_t i = 0; i < m_numWorkers; ++i) {
            try {
                // Launch jthread. Pass the loop method, the pool address, and the worker index.
                m_threads.emplace_back(&ThreadPoolExecutor::workerLoop, this, i);
            }
            catch (const std::system_error&) {
                // 🚨 CRITICAL OS FAILURE: Process descriptor or thread limits exceeded!
                m_stopping.store(true, std::memory_order_release);
                m_notifier.notify_all(); // Wake up any workers that managed to fall asleep.

                // The jthread destructors will automatically join() all successfully launched threads.
                m_threads.clear();

                return std::unexpected(Error::worker_start_failed);
            }
        }

        return {};
    }

    void ThreadPoolExecutor::workerLoop(size_t id) noexcept {
        WorkerContext& ctx = m_workers[id];
        ctx.m_serviceQueueConsumerToken.emplace(ctx.m_serviceQueue);
        ctx.m_incomingQueueConsumerToken.emplace(m_incomingQueue);

        // Инициализируем вшитый контекст продолжения прямо перед пуском
        ctx.m_continuation = WorkerContext::WorkerExecutor{&ctx, this};
        ctx.m_randomState = id + 1 | 1u;
        m_currentWorker = &ctx;
        ThreadPinnedExecutorGuard currentThreadPinnedExecutorGuard{&ctx.m_continuation};

        runWorkerLoop(&ctx, [this, &ctx]() noexcept {
            return m_stopping.load(std::memory_order_acquire) &&
                   ctx.m_queue.empty() &&
                   ctx.m_serviceQueueSize.load(std::memory_order_acquire) == 0 &&
                   m_incomingCount.load(std::memory_order_acquire) == 0;
        });


        m_currentWorker = nullptr;
    }

    detail::CoroutineWorkItem ThreadPoolExecutor::dequeueTask(WorkerContext* ctx) {
        // ШАГ 0: Пакетная вычистка Шага 0 (Приоритетная служебная очередь)
        detail::CoroutineWorkItem targetItem;
        if (ctx->m_serviceQueue.try_dequeue(*ctx->m_serviceQueueConsumerToken, targetItem) &&
            targetItem.coroutine) {
            ctx->m_serviceQueueSize.fetch_sub(1, std::memory_order_acq_rel);
            return targetItem;
        }

        // ШАГ 1: Локальная дека Chase-Lev (Молниеносный LIFO воркера)
        if (auto item = ctx->m_queue.pop(); item.coroutine) {
            return item;
        }

        // ШАГ 2: Входящая глобальная воронка пула задач (FIFO общего склада)
        uint64_t const incomingCount = m_incomingCount.load(std::memory_order_acquire);
        if (incomingCount > 0) {
            detail::CoroutineWorkItem globalItem;
            if (m_incomingQueue.try_dequeue(*ctx->m_incomingQueueConsumerToken, globalItem) &&
                globalItem.coroutine) {
                m_incomingCount.fetch_sub(1, std::memory_order_relaxed);
                return globalItem;
            }
        }

        // ШАГ 3: Рандомизированное Work-Stealing у коллег по пулу (Xorshift FIFO с головы)
        ctx->m_randomState ^= ctx->m_randomState << 13;
        ctx->m_randomState ^= ctx->m_randomState >> 17;
        ctx->m_randomState ^= ctx->m_randomState << 5;

        size_t const startVictimId = ctx->m_randomState % m_numWorkers;

        detail::CoroutineWorkItem stolenItem;
        for (size_t i = 0; i < m_numWorkers; ++i) {
            size_t const victimId = (startVictimId + i) % m_numWorkers;

            if (victimId != ctx->m_id) {
                if (auto item = m_workers[victimId].m_queue.steal(); item.coroutine) {
                    stolenItem = item;
                    break;
                }
            }
        }
        if (stolenItem.coroutine) {
            return stolenItem;
        }
        return {};
    }

    template <typename StopPred>
    void ThreadPoolExecutor::runWorkerLoop(WorkerContext* ctx, StopPred&& shouldStop) noexcept {
        uint32_t spin = 0;
        while (!shouldStop()) {
            if (auto item = dequeueTask(ctx); item.coroutine) {
                spin = 0;
                detail::resumeCoroutine(item);
                continue;
            }

            if (spin < 500) {
            #if defined(_MSC_VER) || defined(__x86_64__) || defined(__i386__)
                _mm_pause();
            #endif
                ++spin;
            } else {
                m_sleepingWorkerCount.fetch_add(1, std::memory_order_acq_rel);
                m_notifier.wait([this, ctx, &shouldStop]() noexcept {
                    if (shouldStop()) [[unlikely]] return true;
                    if (m_stopping.load(std::memory_order_acquire)) [[unlikely]] return true;

                    if (ctx->m_serviceQueueSize.load(std::memory_order_acquire) > 0) return true;
                    if (!ctx->m_queue.empty()) return true;
                    if (m_incomingCount.load(std::memory_order_acquire) > 0) return true;
                    for (size_t workerId = 0; workerId < m_numWorkers; ++workerId) {
                        if (workerId != ctx->m_id && !m_workers[workerId].m_queue.empty()) return true;
                    }
                    return false;
                });
                m_sleepingWorkerCount.fetch_sub(1, std::memory_order_acq_rel);
                spin = 0;
            }
        }
    }
}
