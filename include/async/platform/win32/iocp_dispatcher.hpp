#pragma once

#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <Windows.h>

#include <concurrentqueue.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <coroutine>
#include <expected>
#include <thread>

#include <async/error.hpp>
#include <async/async_runtime.hpp>
#include <async/mi_allocator.hpp>

namespace shuttle::async::win32 {

    /// Dedicated IOCP poller. Completion callbacks run here and should submit
    /// coroutine continuations to their chosen executor rather than resume them.
    class IocpDispatcher final {
    public:
        struct PendingIoRegistration {
            OVERLAPPED* overlapped{};
            IntrusiveStrongRef<IAsyncRuntimeOperation> operation;
            PendingIoRegistration* next{};
        };

        struct TimerRegistration {
            std::chrono::steady_clock::time_point deadline{};
            IntrusiveStrongRef<IAsyncRuntimeOperation> operation;
            TimerRegistration* next{};
        };

        class ConstructionKey {
            ConstructionKey() noexcept = default;
            friend class IocpDispatcher;
        };

        using CompletionHandler = void (*)(
            ULONG_PTR completionKey,
            DWORD bytesTransferred,
            DWORD error,
            OVERLAPPED* overlapped) noexcept;
        explicit IocpDispatcher(
            ConstructionKey,
            CompletionHandler completionHandler) noexcept
            : m_completionHandler{completionHandler} {}

        IocpDispatcher(IocpDispatcher const&) = delete;
        IocpDispatcher& operator=(IocpDispatcher const&) = delete;
        IocpDispatcher(IocpDispatcher&&) = delete;
        IocpDispatcher& operator=(IocpDispatcher&&) = delete;
        ~IocpDispatcher() noexcept;

        [[nodiscard]] static Result<MiUniquePtr<IocpDispatcher>> create(
            CompletionHandler completionHandler) noexcept;

        /// Associate an overlapped handle; keep it alive until its I/O completes.
        [[nodiscard]] Result<IntrusivePtr<IAsyncRuntimeOperation>> associateHandle(
            HANDLE handle,
            ULONG_PTR completionKey) noexcept;

        /// Associates an overlapped handle directly; intended for synchronous
        /// resource factories that must return a usable wrapper.
        [[nodiscard]] Status associateHandleImmediately(
            HANDLE handle,
            ULONG_PTR completionKey) noexcept;

        /// Queue an intrusive operation for execution by the dispatcher thread.
        [[nodiscard]] Status postOperation(
            IntrusivePtr<IAsyncRuntimeOperation>& operation) noexcept;

        /// Registers an overlapped request initiated on the dispatcher thread.
        [[nodiscard]] Status registerIoCompletion(
            PendingIoRegistration& registration,
            OVERLAPPED* overlapped,
            IntrusiveStrongRef<IAsyncRuntimeOperation> const& operation) noexcept;

        /// Removes a registered request when the initiating API fails immediately.
        void unregisterIoCompletion(
            PendingIoRegistration& registration) noexcept;

        /// Registers a one-shot timer from the IOCP thread.
        [[nodiscard]] Status registerTimer(
            TimerRegistration& registration,
            std::chrono::steady_clock::time_point deadline,
            IntrusiveStrongRef<IAsyncRuntimeOperation> const& operation) noexcept;

        /// Submit a synthetic IOCP packet for timers, events, or user notifications.
        [[nodiscard]] Status postCompletionPacket(
            ULONG_PTR completionKey,
            DWORD bytesTransferred,
            OVERLAPPED* overlapped) noexcept;

        /// Cancels pending I/O, drains its completions, and joins the dispatcher thread.
        [[nodiscard]] Status shutdown() noexcept;

        [[nodiscard]] DWORD lastWin32Error() const noexcept {
            return m_lastWin32Error.load(std::memory_order_acquire);
        }

    private:
        static constexpr std::uint32_t STOPPING_BIT = std::uint32_t{1} << 31;
        static constexpr std::uint32_t ACTIVE_SUBMISSIONS_MASK = ~STOPPING_BIT;
        static constexpr ULONG_PTR WAKE_COMPLETION_KEY = 1;
        static constexpr ULONG_PTR STOP_COMPLETION_KEY = 2;
        static constexpr DWORD QUEUE_POLL_INTERVAL_MS = 100;

        [[nodiscard]] Status start() noexcept;
        void workerLoop() noexcept;
        void drainOperations() noexcept;
        void fireDueTimers(bool shuttingDown = false) noexcept;
        [[nodiscard]] DWORD nextTimerWait() const noexcept;
        [[nodiscard]] bool beginSubmission() noexcept;
        void endSubmission() noexcept;

        HANDLE m_port{nullptr};
        CompletionHandler m_completionHandler{};
        moodycamel::ConcurrentQueue<
            IntrusiveStrongRef<IAsyncRuntimeOperation>> m_operations;
        std::atomic<std::uint32_t> m_lifecycle{0};
        std::atomic_bool m_started{false};
        std::atomic<DWORD> m_lastWin32Error{ERROR_SUCCESS};
        PendingIoRegistration* m_pendingOperations{};
        TimerRegistration* m_timers{};
        std::jthread m_worker;
    };

}
