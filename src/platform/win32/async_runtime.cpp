#include <async/platform/win32/async_runtime.hpp>

#include <new>
#include <optional>
#include <limits>
#include <utility>

#include <async/async_io.hpp>
#include <async/detail/coroutine_frame_stack.hpp>
#include <async/thread_pool_executor/thread_pool_executor.hpp>

namespace shuttle::async::win32 {
    namespace {

        static_assert(std::atomic<std::uint32_t>::is_always_lock_free);
        static_assert(std::atomic<void*>::is_always_lock_free);
        static_assert(std::atomic<IocpDispatcher*>::is_always_lock_free);

        class Win32RuntimeState final : public IntrusiveRefCounted {
            static constexpr std::uint32_t STOPPING_BIT = std::uint32_t{1} << 31;
            static constexpr std::uint32_t ACTIVE_MASK = ~STOPPING_BIT;

        public:
            class DispatcherLease {
            public:
                DispatcherLease() noexcept = default;
                DispatcherLease(DispatcherLease const&) = delete;
                DispatcherLease& operator=(DispatcherLease const&) = delete;
                DispatcherLease(DispatcherLease&& other) noexcept
                    : m_state{std::exchange(other.m_state, nullptr)},
                      m_dispatcher{std::exchange(other.m_dispatcher, nullptr)} {}
                DispatcherLease& operator=(DispatcherLease&& other) noexcept {
                    if (this != &other) {
                        reset();
                        m_state = std::exchange(other.m_state, nullptr);
                        m_dispatcher = std::exchange(other.m_dispatcher, nullptr);
                    }
                    return *this;
                }
                ~DispatcherLease() { reset(); }

                [[nodiscard]] IocpDispatcher* get() const noexcept {
                    return m_dispatcher;
                }
                [[nodiscard]] explicit operator bool() const noexcept {
                    return m_dispatcher != nullptr;
                }

                void reset() noexcept {
                    if (auto* state = std::exchange(m_state, nullptr)) {
                        state->m_lifecycle.fetch_sub(1, std::memory_order_release);
                        m_dispatcher = nullptr;
                    }
                }

            private:
                friend class Win32RuntimeState;
                DispatcherLease(
                    Win32RuntimeState* state,
                    IocpDispatcher* dispatcher) noexcept
                    : m_state{state}, m_dispatcher{dispatcher} {}

                Win32RuntimeState* m_state{};
                IocpDispatcher* m_dispatcher{};
            };

            void initialize(
                IocpDispatcher* dispatcher,
                IExecutor* threadPool) noexcept {
                m_dispatcher.store(dispatcher, std::memory_order_relaxed);
                m_threadPool.store(threadPool, std::memory_order_relaxed);
            }

            [[nodiscard]] DispatcherLease acquireDispatcher() noexcept {
                auto state = m_lifecycle.load(std::memory_order_acquire);
                while ((state & STOPPING_BIT) == 0) {
                    if ((state & ACTIVE_MASK) == ACTIVE_MASK) {
                        return {};
                    }
                    if (m_lifecycle.compare_exchange_weak(
                            state,
                            state + 1,
                            std::memory_order_acq_rel,
                            std::memory_order_acquire)) {
                        auto* const dispatcher =
                            m_dispatcher.load(std::memory_order_acquire);
                        if (dispatcher != nullptr) {
                            return DispatcherLease{this, dispatcher};
                        }
                        m_lifecycle.fetch_sub(1, std::memory_order_release);
                        return {};
                    }
                }
                return {};
            }

            void stopSubmissions() noexcept {
                m_lifecycle.fetch_or(STOPPING_BIT, std::memory_order_acq_rel);
                auto state = m_lifecycle.load(std::memory_order_acquire);
                while ((state & ACTIVE_MASK) != 0) {
                    state = m_lifecycle.load(std::memory_order_acquire);
                    YieldProcessor();
                }
            }

            void clearDispatcher() noexcept {
                m_dispatcher.store(nullptr, std::memory_order_release);
            }

            void clearThreadPool() noexcept {
                m_threadPool.store(nullptr, std::memory_order_release);
            }

            [[nodiscard]] IExecutor* threadPool() const noexcept {
                return m_threadPool.load(std::memory_order_acquire);
            }

            [[nodiscard]] bool isStopping() const noexcept {
                return (m_lifecycle.load(std::memory_order_acquire)
                    & STOPPING_BIT) != 0;
            }

            void dispatchContinuation(std::coroutine_handle<> continuation) noexcept {
                auto* const threadPool =
                    m_threadPool.load(std::memory_order_acquire);
                auto const submitted = threadPool != nullptr
                    ? threadPool->execute(continuation)
                    : Status{std::unexpected(Error::executor_stopped)};
                if (!submitted) {
                    detail::resumeCoroutine(
                        detail::makeCoroutineWorkItem(continuation));
                }
            }

        private:
            std::atomic<IocpDispatcher*> m_dispatcher{nullptr};
            std::atomic<IExecutor*> m_threadPool{nullptr};
            std::atomic<std::uint32_t> m_lifecycle{0};
        };

        [[nodiscard]] RuntimeResultCode mapWin32Result(DWORD error) noexcept {
            switch (error) {
            case ERROR_SUCCESS: return RuntimeResultCode::success;
            case ERROR_INVALID_PARAMETER: return RuntimeResultCode::invalid_argument;
            case ERROR_ACCESS_DENIED: return RuntimeResultCode::access_denied;
            case ERROR_NOT_ENOUGH_MEMORY:
            case ERROR_OUTOFMEMORY: return RuntimeResultCode::not_enough_memory;
            case ERROR_NOT_SUPPORTED: return RuntimeResultCode::not_supported;
            case ERROR_INVALID_HANDLE: return RuntimeResultCode::invalid_handle;
            case ERROR_FILE_NOT_FOUND: return RuntimeResultCode::file_not_found;
            case ERROR_PATH_NOT_FOUND: return RuntimeResultCode::path_not_found;
            case ERROR_ALREADY_EXISTS:
            case ERROR_FILE_EXISTS: return RuntimeResultCode::file_already_exists;
            case ERROR_SHARING_VIOLATION: return RuntimeResultCode::sharing_violation;
            case ERROR_LOCK_VIOLATION: return RuntimeResultCode::lock_violation;
            case ERROR_IO_DEVICE: return RuntimeResultCode::io_device_error;
            case ERROR_HANDLE_EOF: return RuntimeResultCode::handle_eof;
            case ERROR_IO_INCOMPLETE: return RuntimeResultCode::io_incomplete;
            case ERROR_IO_PENDING: return RuntimeResultCode::io_pending;
            case ERROR_OPERATION_ABORTED:
            case ERROR_CANCELLED: return RuntimeResultCode::operation_cancelled;
            case ERROR_OPEN_FAILED: return RuntimeResultCode::cannot_open_file;
            default: return RuntimeResultCode::unknown_error;
            }
        }

        [[nodiscard]] RuntimeResultCode mapAsyncError(Error error) noexcept {
            switch (error) {
            case Error::allocation_failure:
                return RuntimeResultCode::allocation_failure;
            case Error::invalid_argument:
                return RuntimeResultCode::invalid_argument;
            case Error::executor_stopped:
                return RuntimeResultCode::runtime_stopped;
            default:
                return RuntimeResultCode::unknown_error;
            }
        }

        class Win32RuntimeTimerToken final : public IAsyncRuntimeTimer {
        public:
            Win32RuntimeTimerToken(
                IAsyncRuntime::TimerCallback callback,
                void* context,
                IntrusiveStrongRef<IntrusiveRefCounted>&& contextLifetime,
                bool invokeOnShutdown) noexcept
                : m_callback{callback},
                  m_context{context},
                  m_contextLifetime{std::move(contextLifetime)},
                  m_invokeOnShutdown{invokeOnShutdown} {}

            void cancel() noexcept override {
                State expected = State::pending;
                if (m_state.compare_exchange_strong(
                    expected,
                    State::cancelled,
                    std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                    m_contextLifetime.reset();
                }
            }

            [[nodiscard]] bool isPending() const noexcept {
                return m_state.load(std::memory_order_acquire) == State::pending;
            }

            [[nodiscard]] bool fire(bool runtimeStopping) noexcept {
                if (runtimeStopping && !m_invokeOnShutdown) {
                    cancel();
                    return false;
                }
                State expected = State::pending;
                if (m_state.compare_exchange_strong(
                        expected,
                        State::fired,
                        std::memory_order_acq_rel,
                        std::memory_order_acquire)) {
                    m_callback(m_context);
                    m_contextLifetime.reset();
                    return true;
                }
                return false;
            }

        private:
            enum class State : std::uint8_t {
                pending,
                fired,
                cancelled
            };

            IAsyncRuntime::TimerCallback m_callback{};
            void* m_context{};
            IntrusiveStrongRef<IntrusiveRefCounted> m_contextLifetime;
            bool m_invokeOnShutdown{};
            std::atomic<State> m_state{State::pending};
        };

        class Win32TimerOperation final : public IAsyncRuntimeOperation {
        public:
            Win32TimerOperation(
                IocpDispatcher* dispatcher,
                std::chrono::steady_clock::time_point deadline,
                IntrusiveStrongRef<IAsyncRuntimeTimer>&& timer) noexcept
                : m_dispatcher{dispatcher},
                  m_deadline{deadline},
                  m_timer{std::move(timer)} {}

        private:
            void executeOnIocpThread(
                IntrusiveStrongRef<IAsyncRuntimeOperation> const& self) noexcept override {
                auto const registered = m_dispatcher->registerTimer(
                    m_registration,
                    m_deadline,
                    self);
                if (!registered) {
                    markFailed(registered.error());
                    return;
                }
                markPending();
            }

            void handleTimer(bool runtimeStopping) noexcept override {
                auto* const timer =
                    static_cast<Win32RuntimeTimerToken*>(m_timer.get());
                if (timer->fire(runtimeStopping)) {
                    markCompleted();
                } else {
                    markCancelled();
                }
            }

            [[nodiscard]] bool isTimerCancelled() const noexcept override {
                return !static_cast<Win32RuntimeTimerToken*>(m_timer.get())
                    ->isPending();
            }

            IocpDispatcher* m_dispatcher{};
            IocpDispatcher::TimerRegistration m_registration;
            std::chrono::steady_clock::time_point m_deadline{};
            IntrusiveStrongRef<IAsyncRuntimeTimer> m_timer;
        };

        [[nodiscard]] Status scheduleRuntimeTimer(
            Win32RuntimeState& runtimeState,
            std::chrono::milliseconds duration,
            IAsyncRuntime::TimerCallback callback,
            void* context,
            IntrusiveStrongRef<IntrusiveRefCounted>&& contextLifetime,
            IAsyncRuntime::TimerShutdownPolicy shutdownPolicy) noexcept {
            if (duration < std::chrono::milliseconds::zero()
                || callback == nullptr) {
                return std::unexpected(Error::invalid_argument);
            }

            auto dispatcherLease = runtimeState.acquireDispatcher();
            if (!dispatcherLease) {
                return std::unexpected(Error::executor_stopped);
            }
            auto const now = std::chrono::steady_clock::now();
            auto const remaining =
                std::chrono::steady_clock::time_point::max() - now;
            if (duration > remaining) {
                return std::unexpected(Error::invalid_argument);
            }

            try {
                auto timer =
                    IntrusivePtr<IAsyncRuntimeTimer>::make<
                        Win32RuntimeTimerToken>(
                        callback,
                        context,
                        std::move(contextLifetime),
                        shutdownPolicy
                            == IAsyncRuntime::TimerShutdownPolicy::invoke_callback);
                auto timerRef = timer.tryGetStrongRef();
                if (!timerRef) {
                    return std::unexpected(Error::executor_stopped);
                }
                auto operation =
                    IntrusivePtr<IAsyncRuntimeOperation>::make<
                        Win32TimerOperation>(
                        dispatcherLease.get(),
                        now + duration,
                        std::move(*timerRef));
                return dispatcherLease.get()->postOperation(operation);
            } catch (std::bad_alloc const&) {
                return std::unexpected(Error::allocation_failure);
            }
        }

        class Win32DelayTaskToken final : public IIoTaskToken<void> {
        public:
            explicit Win32DelayTaskToken(
                IntrusiveStrongRef<Win32RuntimeState>&& runtimeState) noexcept
                : m_runtimeState{std::move(runtimeState)} {}

            [[nodiscard]] bool isReady() const noexcept override {
                return m_state.load(std::memory_order_acquire) == State::completed;
            }

            [[nodiscard]] bool awaitSuspend(
                std::coroutine_handle<> continuation) noexcept override {
                m_continuation.store(continuation.address(), std::memory_order_relaxed);
                State expected = State::pending;
                if (m_state.compare_exchange_strong(
                    expected,
                    State::suspended,
                    std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                    return true;
                }
                while (expected == State::completing) {
                    expected = m_state.load(std::memory_order_acquire);
                }
                return false;
            }

            [[nodiscard]] std::expected<void, RuntimeResultCode>
            takeResult() override {
                if (!isReady() || !m_result) {
                    return std::unexpected(RuntimeResultCode::io_incomplete);
                }
                auto result = std::move(*m_result);
                m_result.reset();
                return result;
            }

            void cancel() noexcept override {
                complete(std::unexpected(RuntimeResultCode::operation_cancelled));
            }

            [[nodiscard]] bool runtimeStopping() const noexcept {
                return m_runtimeState->isStopping();
            }

            void complete(
                std::expected<void, RuntimeResultCode>&& result) noexcept {
                State expected = State::pending;
                bool const suspended = !m_state.compare_exchange_strong(
                        expected,
                        State::completing,
                        std::memory_order_acq_rel,
                        std::memory_order_acquire);
                if (suspended) {
                    if (expected != State::suspended) {
                        return;
                    }
                    expected = State::suspended;
                    if (!m_state.compare_exchange_strong(
                            expected,
                            State::completing,
                            std::memory_order_acq_rel,
                            std::memory_order_acquire)) {
                        return;
                    }
                }
                m_result.emplace(std::move(result));
                m_state.store(State::completed, std::memory_order_release);
                if (suspended) {
                    auto const address =
                        m_continuation.exchange(nullptr, std::memory_order_relaxed);
                    if (address != nullptr) {
                        m_runtimeState->dispatchContinuation(
                            std::coroutine_handle<>::from_address(address));
                    }
                }
            }

        private:
            enum class State : std::uint8_t {
                pending,
                suspended,
                completing,
                completed
            };

            IntrusiveStrongRef<Win32RuntimeState> m_runtimeState;
            std::optional<std::expected<void, RuntimeResultCode>> m_result;
            std::atomic<void*> m_continuation{nullptr};
            std::atomic<State> m_state{State::pending};
        };

        class Win32EventTaskToken final : public IIoTaskToken<void> {
        public:
            Win32EventTaskToken(
                IntrusiveStrongRef<Win32RuntimeState>&& runtimeState,
                HANDLE event) noexcept
                : m_runtimeState{std::move(runtimeState)},
                  m_event{event} {}

            [[nodiscard]] bool isReady() const noexcept override {
                return m_state.load(std::memory_order_acquire) == State::completed;
            }

            [[nodiscard]] bool awaitSuspend(
                std::coroutine_handle<> continuation) noexcept override {
                m_continuation.store(continuation.address(), std::memory_order_relaxed);
                State expected = State::pending;
                if (m_state.compare_exchange_strong(
                    expected,
                    State::suspended,
                    std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                    return true;
                }
                while (expected == State::completing) {
                    expected = m_state.load(std::memory_order_acquire);
                }
                return false;
            }

            [[nodiscard]] std::expected<void, RuntimeResultCode>
            takeResult() override {
                if (!isReady() || !m_result) {
                    return std::unexpected(RuntimeResultCode::io_incomplete);
                }
                auto result = std::move(*m_result);
                m_result.reset();
                return result;
            }

            void cancel() noexcept override {
                complete(std::unexpected(
                    RuntimeResultCode::operation_cancelled));
            }

            [[nodiscard]] bool pollEvent() noexcept {
                if (isReady()) return true;
                if (m_runtimeState->isStopping()) {
                    complete(std::unexpected(
                        RuntimeResultCode::runtime_stopped));
                    return true;
                }

                DWORD const result = ::WaitForSingleObject(m_event, 0);
                if (result == WAIT_OBJECT_0) {
                    complete({});
                    return true;
                }
                if (result == WAIT_TIMEOUT) return false;
                if (result == WAIT_FAILED) {
                    complete(std::unexpected(
                        mapWin32Result(::GetLastError())));
                    return true;
                }
                complete(std::unexpected(RuntimeResultCode::unknown_error));
                return true;
            }

            [[nodiscard]] std::optional<IntrusiveStrongRef<Win32RuntimeState>>
            runtimeStateRef() const noexcept {
                return m_runtimeState.tryClone();
            }

            void complete(
                std::expected<void, RuntimeResultCode>&& result) noexcept {
                State expected = State::pending;
                bool const suspended = !m_state.compare_exchange_strong(
                        expected,
                        State::completing,
                        std::memory_order_acq_rel,
                        std::memory_order_acquire);
                if (suspended) {
                    if (expected != State::suspended) return;
                    expected = State::suspended;
                    if (!m_state.compare_exchange_strong(
                            expected,
                            State::completing,
                            std::memory_order_acq_rel,
                            std::memory_order_acquire)) {
                        return;
                    }
                }
                m_result.emplace(std::move(result));
                m_state.store(State::completed, std::memory_order_release);
                if (suspended) {
                    auto const address =
                        m_continuation.exchange(nullptr, std::memory_order_relaxed);
                    if (address != nullptr) {
                        m_runtimeState->dispatchContinuation(
                            std::coroutine_handle<>::from_address(address));
                    }
                }
            }

        private:
            enum class State : std::uint8_t {
                pending,
                suspended,
                completing,
                completed
            };

            IntrusiveStrongRef<Win32RuntimeState> m_runtimeState;
            HANDLE m_event{};
            std::optional<std::expected<void, RuntimeResultCode>> m_result;
            std::atomic<void*> m_continuation{nullptr};
            std::atomic<State> m_state{State::pending};
        };

        class Win32EventPollContext final : public IntrusiveRefCounted {
        public:
            explicit Win32EventPollContext(
                IntrusiveStrongRef<Win32EventTaskToken>&& task) noexcept
                : m_task{std::move(task)} {}

            IntrusiveStrongRef<Win32EventTaskToken> m_task;
        };

        constexpr std::chrono::milliseconds EVENT_POLL_INTERVAL{10};

        void pollEvent(void* context) noexcept {
            auto* const pollContext =
                static_cast<Win32EventPollContext*>(context);
            auto& task = *pollContext->m_task;
            if (task.pollEvent()) return;

            auto taskRef = pollContext->m_task.tryClone();
            if (!taskRef) {
                task.cancel();
                return;
            }
            auto runtimeStateRef = task.runtimeStateRef();
            if (!runtimeStateRef) {
                task.complete(std::unexpected(
                    RuntimeResultCode::runtime_stopped));
                return;
            }

            try {
                auto nextContext =
                    IntrusivePtr<Win32EventPollContext>::make(
                        std::move(*taskRef));
                auto contextRef = nextContext.tryGetStrongRef();
                if (!contextRef) {
                    task.complete(std::unexpected(
                        RuntimeResultCode::runtime_stopped));
                    return;
                }
                auto const scheduled = scheduleRuntimeTimer(
                    **runtimeStateRef,
                    EVENT_POLL_INTERVAL,
                    &pollEvent,
                    nextContext.get(),
                    std::move(*contextRef),
                    IAsyncRuntime::TimerShutdownPolicy::invoke_callback);
                if (!scheduled) {
                    task.complete(std::unexpected(
                        mapAsyncError(scheduled.error())));
                }
            } catch (std::bad_alloc const&) {
                task.complete(std::unexpected(
                    RuntimeResultCode::allocation_failure));
            }
        }

        void completeDelayTimer(void* context) noexcept {
            auto* const token = static_cast<Win32DelayTaskToken*>(context);
            if (token->runtimeStopping()) {
                token->complete(std::unexpected(RuntimeResultCode::runtime_stopped));
            } else {
                token->complete({});
            }
        }

        class Win32IoTaskToken final : public IIoTaskToken<std::size_t> {
        public:
            Win32IoTaskToken(
                IntrusiveStrongRef<Win32RuntimeState>&& runtimeState,
                HANDLE file,
                IntrusiveStrongRef<IAsyncFileToken>&& fileRef) noexcept
                : m_runtimeState{std::move(runtimeState)},
                  m_file{file},
                  m_fileRef{std::move(fileRef)} {}

            [[nodiscard]] bool isReady() const noexcept override {
                return m_awaitState.load(std::memory_order_acquire) == AWAIT_COMPLETED;
            }

            [[nodiscard]] bool awaitSuspend(
                std::coroutine_handle<> continuation) noexcept override {
                m_continuation.store(continuation.address(), std::memory_order_relaxed);
                std::uint8_t expected = AWAIT_PENDING;
                if (m_awaitState.compare_exchange_strong(
                        expected,
                        AWAIT_SUSPENDED,
                        std::memory_order_release,
                        std::memory_order_acquire)) {
                    return true;
                }
                return false;
            }

            [[nodiscard]] std::expected<std::size_t, RuntimeResultCode>
            takeResult() override {
                if (m_awaitState.load(std::memory_order_acquire) != AWAIT_COMPLETED
                    || !m_result) {
                    return std::unexpected(RuntimeResultCode::io_incomplete);
                }
                auto result = std::move(*m_result);
                m_result.reset();
                return result;
            }

            void cancel() noexcept override {
                if (m_awaitState.load(std::memory_order_acquire) == AWAIT_COMPLETED) {
                    return;
                }
                m_cancelRequested.store(true, std::memory_order_release);
                if (m_submitted.load(std::memory_order_acquire)) {
                    static_cast<void>(::CancelIoEx(m_file, &m_overlapped));
                }
            }

            [[nodiscard]] bool beginIoIssue() noexcept {
                return m_awaitState.load(std::memory_order_acquire) != AWAIT_COMPLETED
                    && !m_cancelRequested.load(std::memory_order_acquire);
            }

            void endIoIssue(bool submitted) noexcept {
                m_submitted.store(submitted, std::memory_order_release);
                if (submitted && m_cancelRequested.load(std::memory_order_acquire)) {
                    static_cast<void>(::CancelIoEx(m_file, &m_overlapped));
                }
            }

            [[nodiscard]] bool cancellationRequested() const noexcept {
                return m_cancelRequested.load(std::memory_order_acquire);
            }

            void complete(
                std::expected<std::size_t, RuntimeResultCode>&& result) noexcept {
                m_result.emplace(std::move(result));
                auto const previous = m_awaitState.exchange(
                    AWAIT_COMPLETED, std::memory_order_release);
                if (previous == AWAIT_SUSPENDED) {
                    auto const address =
                        m_continuation.exchange(nullptr, std::memory_order_relaxed);
                    if (address != nullptr) {
                        m_runtimeState->dispatchContinuation(
                            std::coroutine_handle<>::from_address(address));
                    }
                }
            }

            [[nodiscard]] OVERLAPPED* overlapped() noexcept {
                return &m_overlapped;
            }

        private:
            static constexpr std::uint8_t AWAIT_PENDING = 0;
            static constexpr std::uint8_t AWAIT_SUSPENDED = 1;
            static constexpr std::uint8_t AWAIT_COMPLETED = 2;

            IntrusiveStrongRef<Win32RuntimeState> m_runtimeState;
            HANDLE m_file{};
            OVERLAPPED m_overlapped{};
            IntrusiveStrongRef<IAsyncFileToken> m_fileRef;
            std::optional<std::expected<std::size_t, RuntimeResultCode>> m_result;
            std::atomic<void*> m_continuation{nullptr};
            std::atomic<std::uint8_t> m_awaitState{AWAIT_PENDING};
            std::atomic_bool m_cancelRequested{false};
            std::atomic_bool m_submitted{false};
        };

        class Win32FileIoOperation final : public IAsyncRuntimeOperation {
        public:
            Win32FileIoOperation(
                IocpDispatcher* dispatcher,
                HANDLE file,
                bool write,
                void* buffer,
                std::size_t size,
                std::uint64_t offset,
                IntrusiveStrongRef<IAsyncFileToken>&& fileRef,
                IntrusiveStrongRef<IIoTaskToken<std::size_t>>&& taskRef,
                Win32IoTaskToken* task,
                OVERLAPPED* overlapped) noexcept
                : m_dispatcher{dispatcher},
                  m_file{file},
                  m_write{write},
                  m_buffer{buffer},
                  m_size{static_cast<DWORD>(size)},
                  m_fileRef{std::move(fileRef)},
                  m_taskRef{std::move(taskRef)},
                  m_task{task},
                  m_overlapped{overlapped} {
                m_overlapped->Offset = static_cast<DWORD>(offset);
                m_overlapped->OffsetHigh = static_cast<DWORD>(offset >> 32);
            }

        private:
            void executeOnIocpThread(
                IntrusiveStrongRef<IAsyncRuntimeOperation> const& self) noexcept override {
                if (m_task->cancellationRequested()) {
                    m_task->complete(std::unexpected(
                        RuntimeResultCode::operation_cancelled));
                    markCancelled();
                    return;
                }
                if (m_size == 0) {
                    m_task->complete(std::size_t{0});
                    return;
                }
                auto const registered =
                    m_dispatcher->registerIoCompletion(
                        m_pendingRegistration,
                        m_overlapped,
                        self);
                if (!registered) {
                    m_task->complete(std::unexpected(
                        mapAsyncError(registered.error())));
                    markFailed(registered.error());
                    return;
                }

                if (!m_task->beginIoIssue()) {
                    m_dispatcher->unregisterIoCompletion(m_pendingRegistration);
                    m_task->complete(std::unexpected(
                        RuntimeResultCode::operation_cancelled));
                    markCancelled();
                    return;
                }

                DWORD transferred = 0;
                BOOL const succeeded = m_write
                    ? ::WriteFile(
                        m_file,
                        m_buffer,
                        m_size,
                        &transferred,
                        m_overlapped)
                    : ::ReadFile(
                        m_file,
                        m_buffer,
                        m_size,
                        &transferred,
                        m_overlapped);
                DWORD const error = succeeded ? ERROR_SUCCESS : ::GetLastError();
                bool const pending = succeeded || error == ERROR_IO_PENDING;
                m_task->endIoIssue(pending);
                if (!pending) {
                    m_dispatcher->unregisterIoCompletion(m_pendingRegistration);
                    m_task->complete(std::unexpected(mapWin32Result(error)));
                    markFailed(Error::io_operation_failed, error);
                    return;
                }
                markPending();
            }

            void handleIocpCompletion(
                std::uint32_t bytesTransferred,
                std::uint32_t error,
                void*) noexcept override {
                if (error == ERROR_SUCCESS) {
                    m_task->complete(static_cast<std::size_t>(bytesTransferred));
                    markCompleted();
                } else {
                    m_task->complete(std::unexpected(mapWin32Result(error)));
                    if (error == ERROR_OPERATION_ABORTED) {
                        markCancelled();
                    } else {
                        markFailed(Error::io_operation_failed, error);
                    }
                }
            }

            void cancelPendingIo() noexcept override {
                static_cast<void>(::CancelIoEx(m_file, m_overlapped));
            }

            IocpDispatcher* m_dispatcher{};
            IocpDispatcher::PendingIoRegistration m_pendingRegistration;
            HANDLE m_file{};
            bool m_write{false};
            void* m_buffer{};
            DWORD m_size{};
            IntrusiveStrongRef<IAsyncFileToken> m_fileRef;
            IntrusiveStrongRef<IIoTaskToken<std::size_t>> m_taskRef;
            Win32IoTaskToken* m_task{};
            OVERLAPPED* m_overlapped{};
        };

        class Win32FileToken final : public IAsyncFileToken {
        public:
            Win32FileToken(
                HANDLE file,
                IntrusiveStrongRef<Win32RuntimeState>&& runtimeState) noexcept
                : m_file{file}, m_runtimeState{std::move(runtimeState)} {}

            ~Win32FileToken() override {
                if (m_file != INVALID_HANDLE_VALUE) {
                    ::CloseHandle(m_file);
                }
            }

            std::expected<IoTask<std::size_t>, RuntimeResultCode> read(
                void* buffer,
                std::size_t size,
                std::size_t offset,
                IntrusiveStrongRef<IAsyncFileToken>&& ref) override {
                return startIo(false, buffer, size, offset, std::move(ref));
            }

            std::expected<IoTask<std::size_t>, RuntimeResultCode> write(
                void const* buffer,
                std::size_t size,
                std::size_t offset,
                IntrusiveStrongRef<IAsyncFileToken>&& ref) override {
                return startIo(
                    true,
                    const_cast<void*>(buffer),
                    size,
                    offset,
                    std::move(ref));
            }

        private:
            std::expected<IoTask<std::size_t>, RuntimeResultCode> startIo(
                bool write,
                void* buffer,
                std::size_t size,
                std::size_t offset,
                IntrusiveStrongRef<IAsyncFileToken>&& fileRef) {
                constexpr auto maxOffset =
                    (std::numeric_limits<std::uint64_t>::max)();
                if ((size != 0 && buffer == nullptr)
                    || size > (std::numeric_limits<DWORD>::max)()
                    || offset > maxOffset - size) {
                    return std::unexpected(RuntimeResultCode::invalid_argument);
                }

                try {
                    auto runtimeStateRef = m_runtimeState.tryClone();
                    auto taskFileRef = fileRef.tryClone();
                    if (!runtimeStateRef || !taskFileRef) {
                        return std::unexpected(RuntimeResultCode::runtime_stopped);
                    }
                    auto task =
                        IntrusivePtr<IIoTaskToken<std::size_t>>::make<
                            Win32IoTaskToken>(
                            std::move(*runtimeStateRef),
                            m_file,
                            std::move(*taskFileRef));
                    auto taskRef = task.tryGetStrongRef();
                    if (!taskRef) {
                        return std::unexpected(RuntimeResultCode::runtime_stopped);
                    }

                    auto dispatcherLease = m_runtimeState->acquireDispatcher();
                    if (!dispatcherLease) {
                        return std::unexpected(RuntimeResultCode::runtime_stopped);
                    }
                    auto* const dispatcher = dispatcherLease.get();
                    auto* const taskObject =
                        static_cast<Win32IoTaskToken*>(task.get());

                    auto operation =
                        IntrusivePtr<IAsyncRuntimeOperation>::make<
                            Win32FileIoOperation>(
                            dispatcher,
                            m_file,
                            write,
                            buffer,
                            size,
                            static_cast<std::uint64_t>(offset),
                            std::move(fileRef),
                            std::move(*taskRef),
                            taskObject,
                            taskObject->overlapped());
                    auto const queued = dispatcher->postOperation(operation);
                    if (!queued) {
                        return std::unexpected(mapAsyncError(queued.error()));
                    }
                    return IoTask<std::size_t>{std::move(task)};
                } catch (std::bad_alloc const&) {
                    return std::unexpected(RuntimeResultCode::allocation_failure);
                }
            }

            HANDLE m_file{INVALID_HANDLE_VALUE};
            IntrusiveStrongRef<Win32RuntimeState> m_runtimeState;
        };

        [[nodiscard]] Result<void> mapFileOptions(
            FileOptions const& options,
            DWORD& desiredAccess,
            DWORD& shareMode,
            DWORD& disposition,
            DWORD& flags) noexcept {
            switch (options.access) {
            case FileAccessMode::read_only: desiredAccess = GENERIC_READ; break;
            case FileAccessMode::write_only: desiredAccess = GENERIC_WRITE; break;
            case FileAccessMode::read_write:
                desiredAccess = GENERIC_READ | GENERIC_WRITE;
                break;
            default: return std::unexpected(Error::invalid_argument);
            }

            auto const share = static_cast<unsigned int>(options.share);
            constexpr unsigned int validShareBits = 0x7;
            if ((share & ~validShareBits) != 0) {
                return std::unexpected(Error::invalid_argument);
            }
            shareMode = 0;
            if ((share & static_cast<unsigned int>(FileShareMode::share_read)) != 0) {
                shareMode |= FILE_SHARE_READ;
            }
            if ((share & static_cast<unsigned int>(FileShareMode::share_write)) != 0) {
                shareMode |= FILE_SHARE_WRITE;
            }
            if ((share & static_cast<unsigned int>(FileShareMode::share_delete)) != 0) {
                shareMode |= FILE_SHARE_DELETE;
            }

            switch (options.disposition) {
            case FileDisposition::open_existing:
                disposition = OPEN_EXISTING;
                break;
            case FileDisposition::open_always:
                disposition = OPEN_ALWAYS;
                break;
            case FileDisposition::create_new:
                disposition = CREATE_NEW;
                break;
            case FileDisposition::create_always:
                disposition = CREATE_ALWAYS;
                break;
            case FileDisposition::truncate_existing:
                if (options.access == FileAccessMode::read_only) {
                    return std::unexpected(Error::invalid_argument);
                }
                disposition = TRUNCATE_EXISTING;
                break;
            default: return std::unexpected(Error::invalid_argument);
            }

            auto const rawFlags = static_cast<unsigned int>(options.flags);
            constexpr unsigned int validFlags = 0x1ff;
            if ((rawFlags & ~validFlags) != 0) {
                return std::unexpected(Error::invalid_argument);
            }
            auto const hasNonNormalFlags = (rawFlags & ~1u) != 0;
            flags = FILE_FLAG_OVERLAPPED;
            if (!hasNonNormalFlags
                && (rawFlags & static_cast<unsigned int>(FileFlags::attribute_normal)) != 0) {
                flags |= FILE_ATTRIBUTE_NORMAL;
            }
            if ((rawFlags & static_cast<unsigned int>(FileFlags::hidden)) != 0) {
                flags |= FILE_ATTRIBUTE_HIDDEN;
            }
            if ((rawFlags & static_cast<unsigned int>(FileFlags::temporary)) != 0) {
                flags |= FILE_ATTRIBUTE_TEMPORARY;
            }
            if ((rawFlags & static_cast<unsigned int>(FileFlags::delete_on_close)) != 0) {
                flags |= FILE_FLAG_DELETE_ON_CLOSE;
            }
            if ((rawFlags & static_cast<unsigned int>(FileFlags::sequential_scan)) != 0) {
                flags |= FILE_FLAG_SEQUENTIAL_SCAN;
            }
            if ((rawFlags & static_cast<unsigned int>(FileFlags::random_access)) != 0) {
                flags |= FILE_FLAG_RANDOM_ACCESS;
            }
            if ((rawFlags & static_cast<unsigned int>(FileFlags::write_through)) != 0) {
                flags |= FILE_FLAG_WRITE_THROUGH;
            }
            if ((rawFlags & static_cast<unsigned int>(FileFlags::no_buffering)) != 0) {
                flags |= FILE_FLAG_NO_BUFFERING;
            }
            return {};
        }

        class Win32Event final : public IEvent {
        public:
            Win32Event() noexcept
                : IEvent{static_cast<std::uint64_t>(
                      reinterpret_cast<std::uintptr_t>(
                          ::CreateEventW(nullptr, TRUE, FALSE, nullptr)))} {}

            ~Win32Event() override {
                if (auto const handle = nativeHandle()) {
                    static_cast<void>(::CloseHandle(handle));
                }
            }

            void reset() override {
                if (auto const handle = nativeHandle()) {
                    static_cast<void>(::ResetEvent(handle));
                }
            }

            void signal() override {
                if (auto const handle = nativeHandle()) {
                    static_cast<void>(::SetEvent(handle));
                }
            }

        private:
            [[nodiscard]] HANDLE nativeHandle() const noexcept {
                return reinterpret_cast<HANDLE>(
                    static_cast<std::uintptr_t>(getNativeHandle()));
            }
        };

        class Win32AsyncRuntimeImpl final : public IAsyncRuntime {
        public:
            Win32AsyncRuntimeImpl(
                MiUniquePtr<ThreadPoolExecutor>&& threadPool,
                MiUniquePtr<IocpDispatcher>&& dispatcher,
                IExecutor* mainExecutor,
                IntrusivePtr<Win32RuntimeState>&& runtimeState) noexcept
                : m_threadPool{std::move(threadPool)},
                  m_dispatcher{std::move(dispatcher)},
                  m_mainExecutor{mainExecutor},
                  m_runtimeState{std::move(runtimeState)} {
                m_runtimeState->initialize(m_dispatcher.get(), m_threadPool.get());
            }

            ~Win32AsyncRuntimeImpl() override {
                static_cast<void>(shutdown());
            }

            [[nodiscard]] IExecutor* getThreadPoolExecutor() noexcept override {
                return m_runtimeState->threadPool();
            }

            [[nodiscard]] IExecutor* getMainExecutor() noexcept override {
                return m_mainExecutor.load(std::memory_order_acquire);
            }

            [[nodiscard]] IEvent* getEvent() noexcept override {
                auto* const event = new (std::nothrow) Win32Event{};
                if (event == nullptr) {
                    return nullptr;
                }
                if (event->getNativeHandle() == 0) {
                    delete event;
                    return nullptr;
                }
                return event;
            }

            [[nodiscard]] std::expected<AsyncFile, RuntimeResultCode> createFile(
                std::filesystem::path const& path,
                FileOptions const& options) noexcept override {
                if (path.empty()) {
                    return std::unexpected(RuntimeResultCode::invalid_argument);
                }
                auto dispatcherLease = m_runtimeState->acquireDispatcher();
                if (!dispatcherLease) {
                    return std::unexpected(RuntimeResultCode::runtime_stopped);
                }
                DWORD desiredAccess = 0;
                DWORD shareMode = 0;
                DWORD disposition = 0;
                DWORD flags = 0;
                auto const mapped = mapFileOptions(
                    options,
                    desiredAccess,
                    shareMode,
                    disposition,
                    flags);
                if (!mapped) {
                    return std::unexpected(RuntimeResultCode::invalid_argument);
                }

                HANDLE const file = ::CreateFileW(
                    path.c_str(),
                    desiredAccess,
                    shareMode,
                    nullptr,
                    disposition,
                    flags,
                    nullptr);
                if (file == INVALID_HANDLE_VALUE) {
                    return std::unexpected(mapWin32Result(::GetLastError()));
                }

                auto const association =
                    dispatcherLease.get()->associateHandleImmediately(
                    file,
                    reinterpret_cast<ULONG_PTR>(file));
                if (!association) {
                    ::CloseHandle(file);
                    return std::unexpected(
                        association.error()
                            == Error::iocp_handle_association_failed
                            ? mapWin32Result(
                                dispatcherLease.get()->lastWin32Error())
                            : mapAsyncError(association.error()));
                }

                try {
                    auto runtimeStateRef = m_runtimeState.tryGetStrongRef();
                    if (!runtimeStateRef) {
                        ::CloseHandle(file);
                        return std::unexpected(RuntimeResultCode::runtime_stopped);
                    }
                    auto token = IntrusivePtr<IAsyncFileToken>::make<
                        Win32FileToken>(file, std::move(*runtimeStateRef));
                    return AsyncFile{std::move(token)};
                } catch (std::bad_alloc const&) {
                    ::CloseHandle(file);
                    return std::unexpected(RuntimeResultCode::allocation_failure);
                }
            }

            [[nodiscard]] IoTask<void> setTimer(
                std::chrono::milliseconds duration) noexcept override {
                if (duration < std::chrono::milliseconds::zero()) {
                    return IoTask<void>{RuntimeResultCode::invalid_argument};
                }
                try {
                    auto runtimeStateRef = m_runtimeState.tryGetStrongRef();
                    if (!runtimeStateRef) {
                        return IoTask<void>{RuntimeResultCode::runtime_stopped};
                    }
                    auto task =
                        IntrusivePtr<IIoTaskToken<void>>::make<
                            Win32DelayTaskToken>(std::move(*runtimeStateRef));
                    auto taskRef = task.tryGetStrongRef();
                    if (!taskRef) {
                        return IoTask<void>{RuntimeResultCode::runtime_stopped};
                    }
                    auto timer = setTimer(
                        duration,
                        &completeDelayTimer,
                        task.get(),
                        std::move(*taskRef),
                        IAsyncRuntime::TimerShutdownPolicy::invoke_callback);
                    if (!timer) {
                        return IoTask<void>{mapAsyncError(timer.error())};
                    }
                    return IoTask<void>{std::move(task)};
                } catch (std::bad_alloc const&) {
                    return IoTask<void>{RuntimeResultCode::allocation_failure};
                }
            }

            [[nodiscard]] IoTask<void> waitEvent(
                IEvent const& event) noexcept override {
                auto const nativeHandle = event.getNativeHandle();
                if (nativeHandle == 0
                    || nativeHandle
                        == static_cast<std::uint64_t>(
                            reinterpret_cast<std::uintptr_t>(
                                INVALID_HANDLE_VALUE))) {
                    return IoTask<void>{RuntimeResultCode::invalid_handle};
                }

                try {
                    auto runtimeStateRef = m_runtimeState.tryGetStrongRef();
                    if (!runtimeStateRef) {
                        return IoTask<void>{RuntimeResultCode::runtime_stopped};
                    }
                    auto task =
                        IntrusivePtr<Win32EventTaskToken>::make(
                            std::move(*runtimeStateRef),
                            reinterpret_cast<HANDLE>(
                                static_cast<std::uintptr_t>(nativeHandle)));
                    auto taskRef = task.tryGetStrongRef();
                    if (!taskRef) {
                        return IoTask<void>{RuntimeResultCode::runtime_stopped};
                    }
                    auto context =
                        IntrusivePtr<Win32EventPollContext>::make(
                            std::move(*taskRef));
                    auto contextRef = context.tryGetStrongRef();
                    if (!contextRef) {
                        return IoTask<void>{RuntimeResultCode::runtime_stopped};
                    }
                    auto const scheduled = scheduleRuntimeTimer(
                        *m_runtimeState,
                        EVENT_POLL_INTERVAL,
                        &pollEvent,
                        context.get(),
                        std::move(*contextRef),
                        IAsyncRuntime::TimerShutdownPolicy::invoke_callback);
                    if (!scheduled) {
                        return IoTask<void>{mapAsyncError(scheduled.error())};
                    }
                    return IoTask<void>{
                        IntrusivePtr<IIoTaskToken<void>>{std::move(task)}};
                } catch (std::bad_alloc const&) {
                    return IoTask<void>{
                        RuntimeResultCode::allocation_failure};
                }
            }

            [[nodiscard]] Result<IntrusivePtr<IAsyncRuntimeTimer>> setTimer(
                std::chrono::milliseconds duration,
                IAsyncRuntime::TimerCallback callback,
                void* context,
                IntrusiveStrongRef<IntrusiveRefCounted> contextLifetime,
                IAsyncRuntime::TimerShutdownPolicy shutdownPolicy) noexcept override {
                if (duration < std::chrono::milliseconds::zero()
                    || callback == nullptr) {
                    return std::unexpected(Error::invalid_argument);
                }

                auto dispatcherLease = m_runtimeState->acquireDispatcher();
                if (!dispatcherLease) {
                    return std::unexpected(Error::executor_stopped);
                }
                auto const now = std::chrono::steady_clock::now();
                auto const remaining =
                    std::chrono::steady_clock::time_point::max() - now;
                if (duration > remaining) {
                    return std::unexpected(Error::invalid_argument);
                }

                try {
                    auto timer =
                        IntrusivePtr<IAsyncRuntimeTimer>::make<
                            Win32RuntimeTimerToken>(
                            callback,
                            context,
                            std::move(contextLifetime),
                            shutdownPolicy
                                == IAsyncRuntime::TimerShutdownPolicy::invoke_callback);
                    auto timerRef = timer.tryGetStrongRef();
                    if (!timerRef) {
                        return std::unexpected(Error::executor_stopped);
                    }
                    auto operation =
                        IntrusivePtr<IAsyncRuntimeOperation>::make<
                            Win32TimerOperation>(
                            dispatcherLease.get(),
                            now + duration,
                            std::move(*timerRef));
                    auto const queued =
                        dispatcherLease.get()->postOperation(operation);
                    if (!queued) {
                        return std::unexpected(queued.error());
                    }
                    return std::move(timer);
                } catch (std::bad_alloc const&) {
                    return std::unexpected(Error::allocation_failure);
                }
            }

            [[nodiscard]] Status postOperation(
                IntrusivePtr<IAsyncRuntimeOperation>& operation) noexcept override {
                auto dispatcherLease = m_runtimeState->acquireDispatcher();
                if (!dispatcherLease) {
                    return std::unexpected(Error::executor_stopped);
                }
                return dispatcherLease.get()->postOperation(operation);
            }

            [[nodiscard]] Result<IntrusivePtr<IAsyncRuntimeOperation>>
            associateIoHandle(
                std::uintptr_t nativeHandle,
                std::uintptr_t completionKey) noexcept override {
                auto dispatcherLease = m_runtimeState->acquireDispatcher();
                if (!dispatcherLease) {
                    return std::unexpected(Error::executor_stopped);
                }
                return dispatcherLease.get()->associateHandle(
                    reinterpret_cast<HANDLE>(nativeHandle),
                    static_cast<ULONG_PTR>(completionKey));
            }

            [[nodiscard]] Status shutdown() noexcept override {
                ShutdownState expected = ShutdownState::active;
                if (!m_shutdownState.compare_exchange_strong(
                        expected,
                        ShutdownState::stopping,
                        std::memory_order_acq_rel,
                        std::memory_order_acquire)) {
                    while (expected == ShutdownState::stopping) {
                        expected = m_shutdownState.load(std::memory_order_acquire);
                        YieldProcessor();
                    }
                    return m_shutdownResult;
                }

                m_runtimeState->stopSubmissions();
                if (m_dispatcher) {
                    m_shutdownResult = m_dispatcher->shutdown();
                    m_runtimeState->clearDispatcher();
                    m_dispatcher.reset();
                }
                m_runtimeState->clearThreadPool();
                m_threadPool.reset();
                m_mainExecutor.store(nullptr, std::memory_order_release);
                m_shutdownState.store(
                    ShutdownState::complete, std::memory_order_release);
                return m_shutdownResult;
            }

        private:
            enum class ShutdownState : std::uint8_t {
                active,
                stopping,
                complete
            };

            MiUniquePtr<ThreadPoolExecutor> m_threadPool;
            MiUniquePtr<IocpDispatcher> m_dispatcher;
            std::atomic<IExecutor*> m_mainExecutor{};
            std::atomic<ShutdownState> m_shutdownState{ShutdownState::active};
            Status m_shutdownResult{};
            IntrusivePtr<Win32RuntimeState> m_runtimeState;
        };

        [[nodiscard]] Result<AsyncRuntime> createRuntime(
            IExecutor& mainExecutor,
            IocpDispatcher::CompletionHandler completionHandler,
            std::optional<std::size_t> workerCount) noexcept {
            if (completionHandler == nullptr) {
                return std::unexpected(Error::invalid_argument);
            }

            auto threadPoolResult = workerCount
                ? ThreadPoolExecutor::create(
                    *workerCount,
                    ThreadPoolExecutor::WorkerCrashCallback{})
                : ThreadPoolExecutor::create();
            if (!threadPoolResult) {
                return std::unexpected(threadPoolResult.error());
            }

            auto dispatcherResult =
                IocpDispatcher::create(completionHandler);
            if (!dispatcherResult) {
                return std::unexpected(dispatcherResult.error());
            }

            try {
                auto runtimeState = IntrusivePtr<Win32RuntimeState>::make();
                auto runtime =
                    IntrusivePtr<IAsyncRuntime>::make<Win32AsyncRuntimeImpl>(
                        std::move(*threadPoolResult),
                        std::move(*dispatcherResult),
                        &mainExecutor,
                        std::move(runtimeState));
                return AsyncRuntime{std::move(runtime)};
            } catch (std::bad_alloc const&) {
                return std::unexpected(Error::allocation_failure);
            }
        }

    }

    Result<AsyncRuntime> Win32AsyncRuntime::create(
        IExecutor& mainExecutor,
        IocpDispatcher::CompletionHandler completionHandler) noexcept {
        return createRuntime(mainExecutor, completionHandler, std::nullopt);
    }

    Result<AsyncRuntime> Win32AsyncRuntime::create(
        IExecutor& mainExecutor,
        IocpDispatcher::CompletionHandler completionHandler,
        std::size_t workerCount) noexcept {
        return createRuntime(mainExecutor, completionHandler, workerCount);
    }

}
