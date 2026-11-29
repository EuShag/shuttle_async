#include <async/platform/win32/iocp_dispatcher.hpp>

#include <algorithm>
#include <new>
#include <system_error>
#include <variant>

namespace shuttle::async::win32 {
    namespace {

        struct AssociateHandlePayload {
            HANDLE port{};
            HANDLE handle{};
            ULONG_PTR completionKey{};
        };

        class AssociateHandleOperation final : public IAsyncRuntimeOperation {
        public:
            explicit AssociateHandleOperation(
                AssociateHandlePayload payload) noexcept
                : m_payload{payload} {}

        private:
            void executeOnIocpThread(
                IntrusiveStrongRef<IAsyncRuntimeOperation> const&) noexcept override {
                std::visit([this](AssociateHandlePayload const& request) noexcept {
                    HANDLE const associated = ::CreateIoCompletionPort(
                        request.handle,
                        request.port,
                        request.completionKey,
                        0);
                    if (associated != request.port) {
                        DWORD const error = ::GetLastError();
                        markFailed(
                            Error::iocp_handle_association_failed,
                            error);
                    }
                }, m_payload);
            }

            std::variant<AssociateHandlePayload> m_payload;
        };

    }

    IocpDispatcher::~IocpDispatcher() noexcept {
        static_cast<void>(shutdown());
    }

    Result<MiUniquePtr<IocpDispatcher>> IocpDispatcher::create(
        CompletionHandler completionHandler) noexcept {
        if (completionHandler == nullptr) {
            return std::unexpected(Error::invalid_argument);
        }

        auto dispatcher = mi_make_unique_nothrow<IocpDispatcher>(
            ConstructionKey{}, completionHandler);
        if (!dispatcher) {
            return std::unexpected(Error::allocation_failure);
        }

        auto const started = dispatcher->start();
        if (!started) {
            return std::unexpected(started.error());
        }
        return dispatcher;
    }

    Status IocpDispatcher::start() noexcept {
        m_port = ::CreateIoCompletionPort(
            INVALID_HANDLE_VALUE, nullptr, 0, 1);
        if (m_port == nullptr) {
            m_lastWin32Error.store(::GetLastError(), std::memory_order_release);
            return std::unexpected(Error::iocp_port_create_failed);
        }

        try {
            m_worker = std::jthread{&IocpDispatcher::workerLoop, this};
        } catch (std::system_error const&) {
            ::CloseHandle(m_port);
            m_port = nullptr;
            return std::unexpected(Error::worker_start_failed);
        }
        m_started.store(true, std::memory_order_release);
        return {};
    }

    Result<IntrusivePtr<IAsyncRuntimeOperation>>
    IocpDispatcher::associateHandle(
        HANDLE handle,
        ULONG_PTR completionKey) noexcept {
        if (handle == nullptr || handle == INVALID_HANDLE_VALUE) {
            return std::unexpected(Error::invalid_argument);
        }
        if (!beginSubmission()) {
            return std::unexpected(Error::executor_stopped);
        }

        IntrusivePtr<IAsyncRuntimeOperation> operation;
        try {
            operation =
                IntrusivePtr<IAsyncRuntimeOperation>::make<
                    AssociateHandleOperation>(
                    AssociateHandlePayload{m_port, handle, completionKey});
        } catch (std::bad_alloc const&) {
            endSubmission();
            return std::unexpected(Error::allocation_failure);
        }

        auto const queued = postOperation(operation);
        endSubmission();
        if (!queued) {
            return std::unexpected(queued.error());
        }
        return std::move(operation);
    }

    Status IocpDispatcher::associateHandleImmediately(
        HANDLE handle,
        ULONG_PTR completionKey) noexcept {
        if (handle == nullptr || handle == INVALID_HANDLE_VALUE) {
            return std::unexpected(Error::invalid_argument);
        }
        if (!beginSubmission()) {
            return std::unexpected(Error::executor_stopped);
        }

        HANDLE const associated = ::CreateIoCompletionPort(
            handle,
            m_port,
            completionKey,
            0);
        DWORD const error = associated == m_port
            ? ERROR_SUCCESS
            : ::GetLastError();
        endSubmission();
        if (error != ERROR_SUCCESS) {
            m_lastWin32Error.store(error, std::memory_order_release);
            return std::unexpected(Error::iocp_handle_association_failed);
        }
        return {};
    }

    Status IocpDispatcher::postOperation(
        IntrusivePtr<IAsyncRuntimeOperation>& operation) noexcept {
        if (!operation) {
            return std::unexpected(Error::invalid_argument);
        }
        if (!beginSubmission()) {
            return std::unexpected(Error::executor_stopped);
        }

        if (!operation->markQueued()) {
            endSubmission();
            return std::unexpected(Error::invalid_argument);
        }

        auto queuedRef = operation.tryGetStrongRef();
        if (!queuedRef) {
            endSubmission();
            operation->markFailed(Error::executor_stopped);
            return std::unexpected(Error::executor_stopped);
        }

        bool enqueued = false;
        try {
            enqueued = m_operations.enqueue(std::move(*queuedRef));
        } catch (std::bad_alloc const&) {
            endSubmission();
            operation->markFailed(Error::allocation_failure);
            return std::unexpected(Error::allocation_failure);
        }
        if (!enqueued) {
            endSubmission();
            operation->markFailed(Error::queue_enqueue_failed);
            return std::unexpected(Error::queue_enqueue_failed);
        }

        if (!::PostQueuedCompletionStatus(
                m_port, 0, WAKE_COMPLETION_KEY, nullptr)) {
            m_lastWin32Error.store(::GetLastError(), std::memory_order_release);
        }
        endSubmission();
        return {};
    }

    Status IocpDispatcher::registerIoCompletion(
        PendingIoRegistration& registration,
        OVERLAPPED* overlapped,
        IntrusiveStrongRef<IAsyncRuntimeOperation> const& operation) noexcept {
        if (overlapped == nullptr || !operation || registration.operation) {
            return std::unexpected(Error::invalid_argument);
        }
        auto reference = operation.tryClone();
        if (!reference) {
            return std::unexpected(Error::executor_stopped);
        }
        registration.overlapped = overlapped;
        registration.operation = std::move(*reference);
        registration.next = m_pendingOperations;
        m_pendingOperations = &registration;
        return {};
    }

    void IocpDispatcher::unregisterIoCompletion(
        PendingIoRegistration& registration) noexcept {
        auto** current = &m_pendingOperations;
        while (*current != nullptr && *current != &registration) {
            current = &(*current)->next;
        }
        if (*current == &registration) {
            *current = registration.next;
            registration.next = nullptr;
            registration.overlapped = nullptr;
            registration.operation.reset();
        }
    }

    Status IocpDispatcher::registerTimer(
        TimerRegistration& registration,
        std::chrono::steady_clock::time_point deadline,
        IntrusiveStrongRef<IAsyncRuntimeOperation> const& operation) noexcept {
        if (!operation || registration.operation) {
            return std::unexpected(Error::invalid_argument);
        }
        auto reference = operation.tryClone();
        if (!reference) {
            return std::unexpected(Error::executor_stopped);
        }
        registration.deadline = deadline;
        registration.operation = std::move(*reference);
        auto** current = &m_timers;
        while (*current != nullptr && (*current)->deadline <= deadline) {
            current = &(*current)->next;
        }
        registration.next = *current;
        *current = &registration;
        return {};
    }

    Status IocpDispatcher::postCompletionPacket(
        ULONG_PTR completionKey,
        DWORD bytesTransferred,
        OVERLAPPED* overlapped) noexcept {
        if (overlapped == nullptr
            && (completionKey == WAKE_COMPLETION_KEY
                || completionKey == STOP_COMPLETION_KEY)) {
            return std::unexpected(Error::invalid_argument);
        }
        if (!beginSubmission()) {
            return std::unexpected(Error::executor_stopped);
        }

        BOOL const posted = ::PostQueuedCompletionStatus(
            m_port, bytesTransferred, completionKey, overlapped);
        DWORD const error = posted ? ERROR_SUCCESS : ::GetLastError();
        endSubmission();
        if (!posted) {
            m_lastWin32Error.store(error, std::memory_order_release);
            return std::unexpected(Error::iocp_post_failed);
        }
        return {};
    }

    Status IocpDispatcher::shutdown() noexcept {
        if (m_port == nullptr) {
            return {};
        }

        m_lifecycle.fetch_or(STOPPING_BIT, std::memory_order_acq_rel);
        std::uint32_t state = m_lifecycle.load(std::memory_order_acquire);
        while ((state & ACTIVE_SUBMISSIONS_MASK) != 0) {
            state = m_lifecycle.load(std::memory_order_acquire);
            YieldProcessor();
        }

        bool const stopPosted = ::PostQueuedCompletionStatus(
            m_port, 0, STOP_COMPLETION_KEY, nullptr) != FALSE;
        DWORD const postError = stopPosted ? ERROR_SUCCESS : ::GetLastError();
        if (!stopPosted) {
            m_lastWin32Error.store(postError, std::memory_order_release);
        }

        if (m_worker.joinable()) {
            m_worker.join();
        }
        m_started.store(false, std::memory_order_release);
        ::CloseHandle(m_port);
        m_port = nullptr;

        return stopPosted
            ? Status{}
            : Status{std::unexpected(Error::iocp_post_failed)};
    }

    bool IocpDispatcher::beginSubmission() noexcept {
        if (!m_started.load(std::memory_order_acquire)) {
            return false;
        }

        std::uint32_t state = m_lifecycle.load(std::memory_order_acquire);
        while ((state & STOPPING_BIT) == 0) {
            if ((state & ACTIVE_SUBMISSIONS_MASK) == ACTIVE_SUBMISSIONS_MASK) {
                return false;
            }
            if (m_lifecycle.compare_exchange_weak(
                    state,
                    state + 1,
                    std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    }

    void IocpDispatcher::endSubmission() noexcept {
        m_lifecycle.fetch_sub(1, std::memory_order_acq_rel);
    }

    void IocpDispatcher::drainOperations() noexcept {
        IntrusiveStrongRef<IAsyncRuntimeOperation> operation;
        while (m_operations.try_dequeue(operation)) {
            operation->dispatchOnIocpThread(operation);
            operation.reset();
        }
    }

    void IocpDispatcher::fireDueTimers(bool shuttingDown) noexcept {
        auto const now = std::chrono::steady_clock::now();
        auto** current = &m_timers;
        while (*current != nullptr) {
            auto* const registration = *current;
            if (!shuttingDown
                && registration->deadline > now
                && !registration->operation->isTimerCancelled()) {
                current = &registration->next;
                continue;
            }
            *current = registration->next;
            registration->next = nullptr;
            auto operation = std::move(registration->operation);
            operation->dispatchTimerOnIocpThread(shuttingDown);
        }
    }

    DWORD IocpDispatcher::nextTimerWait() const noexcept {
        if (m_timers == nullptr) {
            return QUEUE_POLL_INTERVAL_MS;
        }
        auto const now = std::chrono::steady_clock::now();
        if (m_timers->deadline <= now) {
            return 0;
        }
        auto const remaining = m_timers->deadline - now;
        auto const wholeMilliseconds =
            std::chrono::duration_cast<std::chrono::milliseconds>(remaining);
        auto const roundedMilliseconds =
            wholeMilliseconds + (wholeMilliseconds < remaining
                ? std::chrono::milliseconds{1}
                : std::chrono::milliseconds{0});
        auto const capped = (std::min)(
            roundedMilliseconds.count(),
            static_cast<std::chrono::milliseconds::rep>(
                QUEUE_POLL_INTERVAL_MS));
        return static_cast<DWORD>(capped);
    }

    void IocpDispatcher::workerLoop() noexcept {
        bool shutdownCancellationRequested = false;
        while (true) {
            drainOperations();
            fireDueTimers();

            DWORD bytesTransferred = 0;
            ULONG_PTR completionKey = 0;
            OVERLAPPED* overlapped = nullptr;
            BOOL const succeeded = ::GetQueuedCompletionStatus(
                m_port,
                &bytesTransferred,
                &completionKey,
                &overlapped,
                nextTimerWait());
            DWORD const error = succeeded ? ERROR_SUCCESS : ::GetLastError();
            fireDueTimers();

            if (overlapped == nullptr
                && completionKey == STOP_COMPLETION_KEY) {
                drainOperations();
                if (!shutdownCancellationRequested) {
                    for (auto* pending = m_pendingOperations;
                         pending != nullptr;
                         pending = pending->next) {
                        pending->operation->cancelPendingIo();
                    }
                    shutdownCancellationRequested = true;
                }
                fireDueTimers(true);
                if (m_pendingOperations == nullptr) {
                    return;
                }
                continue;
            }
            if (overlapped == nullptr
                && completionKey == WAKE_COMPLETION_KEY
                && succeeded) {
                continue;
            }
            if (overlapped == nullptr
                && !succeeded
                && error == WAIT_TIMEOUT) {
                if ((m_lifecycle.load(std::memory_order_acquire)
                     & STOPPING_BIT) != 0) {
                    if (!shutdownCancellationRequested) {
                        for (auto* pending = m_pendingOperations;
                             pending != nullptr;
                             pending = pending->next) {
                            pending->operation->cancelPendingIo();
                        }
                        shutdownCancellationRequested = true;
                    }
                    fireDueTimers(true);
                    if (m_pendingOperations == nullptr) {
                        drainOperations();
                        return;
                    }
                }
                continue;
            }

            if (overlapped != nullptr) {
                auto** current = &m_pendingOperations;
                while (*current != nullptr
                    && (*current)->overlapped != overlapped) {
                    current = &(*current)->next;
                }
                if (*current != nullptr) {
                    auto* const registration = *current;
                    *current = registration->next;
                    registration->next = nullptr;
                    registration->overlapped = nullptr;
                    auto operation = std::move(registration->operation);
                    operation->handleIocpCompletion(
                        bytesTransferred,
                        error,
                        overlapped);
                    continue;
                }
            }

            m_completionHandler(
                completionKey,
                bytesTransferred,
                error,
                overlapped);
        }
    }

}
