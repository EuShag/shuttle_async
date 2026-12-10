//
// Created by Shagu on 31.10.2026.
//

#ifndef SHUTTLE_ASYNC_TASK_HPP
#define SHUTTLE_ASYNC_TASK_HPP
#include <cassert>
#include <chrono>
#include <cstddef>
#include <concepts>
#include <coroutine>
#include <cstdint>
#include <exception>
#include <expected>
#include <memory>
#include <new>
#include <optional>
#include <type_traits>
#include <utility>
#include <variant>

#include "concurrentqueue.h"
#include "coroutine_scope.hpp"
#include "detail/coroutine_node.hpp"
#include "detail/wait_node.hpp"
#include "error.hpp"
#include "async_runtime.hpp"
#include "mi_allocator.hpp"
#include "task_control_block_base.hpp"

namespace shuttle::async {
    class CoroutineScope;
    class IAsyncRuntime;

    template<typename T>
    class Task;

    template<typename T>
    [[nodiscard]] std::expected<T, TaskStatus> runBlocking(
        Task<T>&& task,
        IAsyncRuntime* runtime = nullptr);

    template<typename T>
    class UniqueTask;

    template<typename T>
    class SharedTask;

    template<typename T>
    class TaskControlBlock;

    template<typename T>
    class TaskAwaiter;

    template<typename T>
    class UniqueTaskAwaiter;

    template<typename T>
    class UniqueTaskResult;

    template<typename T>
    class SharedTaskAwaiter;

    template<typename T>
    class SharedTaskResult;

    template<typename Awaitable>
    class AwaiterBuilder;

    template<typename Awaiter>
    class ResumeOnAwaiter;

    template<typename Awaiter>
    class TimeoutAwaiter;

    template<typename T>
    class TaskReturnValue;

    namespace detail {
        template<typename Awaitable>
        decltype(auto) getAwaiter(Awaitable&& awaitable) {
            if constexpr (requires {
                std::forward<Awaitable>(awaitable).operator co_await();
            }) {
                return std::forward<Awaitable>(awaitable).operator co_await();
            }
            else if constexpr (requires {
                operator co_await(std::forward<Awaitable>(awaitable));
            }) {
                return operator co_await(std::forward<Awaitable>(awaitable));
            }
            else {
                return std::forward<Awaitable>(awaitable);
            }
        }

        template<typename Awaiter>
        class AwaiterWrapper {
        public:
            explicit AwaiterWrapper(Awaiter awaiter)
                noexcept(std::is_nothrow_constructible_v<Awaiter, Awaiter&&>)
                : m_awaiter(std::forward<Awaiter>(awaiter)) {}

            [[nodiscard]] decltype(auto) await_ready()
                noexcept(noexcept(m_awaiter.await_ready())) {
                return m_awaiter.await_ready();
            }

            template<typename Promise>
            [[nodiscard]] auto await_suspend(
                std::coroutine_handle<Promise> coroutine)
                noexcept(noexcept(m_awaiter.await_suspend(coroutine))) {
                using Result = decltype(m_awaiter.await_suspend(coroutine));
                if constexpr (std::is_void_v<Result>) {
                    m_awaiter.await_suspend(coroutine);
                }
                else if constexpr (std::is_same_v<Result, bool>) {
                    const bool suspended = m_awaiter.await_suspend(coroutine);
                    return suspended;
                }
                else {
                    return m_awaiter.await_suspend(coroutine);
                }
            }

            [[nodiscard]] decltype(auto) await_resume()
                noexcept(noexcept(m_awaiter.await_resume())) {
                return m_awaiter.await_resume();
            }

            void cancel() noexcept {
                if constexpr (requires { m_awaiter.cancel(); }) {
                    m_awaiter.cancel();
                }
            }

        private:
            Awaiter m_awaiter;
        };

        template<typename Awaitable>
        auto makeAwaiterWrapper(Awaitable&& awaitable) {
            decltype(auto) awaiter = getAwaiter(std::forward<Awaitable>(awaitable));
            using AwaiterType = std::conditional_t<
                std::is_lvalue_reference_v<decltype(awaiter)>,
                decltype(awaiter),
                std::remove_cvref_t<decltype(awaiter)>>;
            return AwaiterWrapper<AwaiterType>{
                std::forward<decltype(awaiter)>(awaiter)};
        }

        template<typename T>
        class TaskOwner {
        public:
            using HandleType = std::coroutine_handle<TaskControlBlock<T>>;

            struct CopyTag {};

            TaskOwner() noexcept = default;

            explicit TaskOwner(HandleType handle) noexcept
                : m_coroHandle(handle) {
                if (m_coroHandle && !m_coroHandle.promise().tryAcquireTask()) {
                    assert(false && "A new task owner must be acquirable");
                    m_coroHandle = nullptr;
                    m_error = Error::invalid_coroutine_handle;
                }
            }

            explicit TaskOwner(Error error) noexcept
                : m_error(error) {}

            TaskOwner(TaskOwner&& other) noexcept
                : m_coroHandle(std::exchange(other.m_coroHandle, nullptr)),
                  m_error(std::exchange(other.m_error, Error::no_error)) {}

            TaskOwner& operator=(TaskOwner&& other) noexcept {
                if (this != &other) {
                    reset();
                    m_coroHandle = std::exchange(other.m_coroHandle, nullptr);
                    m_error = std::exchange(other.m_error, Error::no_error);
                }
                return *this;
            }

            TaskOwner(TaskOwner const& other, CopyTag) noexcept
                : m_coroHandle(other.m_coroHandle), m_error(other.m_error) {
                if (m_coroHandle && !m_coroHandle.promise().tryAcquireTask()) {
                    assert(false && "Copying SharedTask requires an owner reference");
                    m_coroHandle = nullptr;
                    m_error = Error::invalid_coroutine_handle;
                }
            }

            ~TaskOwner() {
                reset();
            }

            void assignCopy(TaskOwner const& other) noexcept {
                const auto nextHandle = other.m_coroHandle;
                if (nextHandle && !nextHandle.promise().tryAcquireTask()) {
                    assert(false && "Copying SharedTask requires an owner reference");
                    return;
                }
                reset();
                m_coroHandle = nextHandle;
                m_error = other.m_error;
            }

            void reset() noexcept {
                if (m_coroHandle) {
                    const auto handle = std::exchange(m_coroHandle, nullptr);
                    handle.promise().releaseTask();
                }
            }

            void detach() noexcept {
                if (m_coroHandle) {
                    const auto handle = std::exchange(m_coroHandle, nullptr);
                    handle.promise().releaseTaskWithoutCancellation();
                }
                m_error = Error::no_error;
            }

            [[nodiscard]] Error error() const noexcept {
                return m_error;
            }

            [[nodiscard]] bool hasHandle() const noexcept {
                return static_cast<bool>(m_coroHandle);
            }

            HandleType m_coroHandle{};
            Error m_error = Error::no_error;
        };
    }

    template<typename T>
    class Task {
    public:
        using promise_type = TaskControlBlock<T>;
        using HandleType = std::coroutine_handle<promise_type>;

        Task(Task const&) = delete;
        Task& operator=(Task const&) = delete;
        Task(Task&&) noexcept = default;
        Task& operator=(Task&&) noexcept = default;
        ~Task() = default;

    protected:
        Task() noexcept = default;
        explicit Task(HandleType handle) noexcept : m_owner(handle) {}
        explicit Task(Error error) noexcept : m_owner(error) {}

        detail::TaskOwner<T> m_owner;

        template<typename>
        friend class TaskControlBlock;
        friend class CoroutineScope;
        template<typename>
        friend class TaskAwaiter;
        template<typename>
        friend class UniqueTask;
        template<typename>
        friend class SharedTask;
        template<typename>
        friend class LaunchBuilder;
        template<typename U>
        friend std::expected<U, TaskStatus> runBlocking(
            Task<U>&& task,
            IAsyncRuntime* runtime);
    };

    template<typename T>
    class LaunchBuilder {
    public:
        enum class StartMode {
            Eager,
            Lazy
        };

        explicit LaunchBuilder(Task<T>&& task) noexcept
            : m_task(std::move(task)) {}

        LaunchBuilder(LaunchBuilder const&) = delete;
        LaunchBuilder& operator=(LaunchBuilder const&) = delete;
        LaunchBuilder(LaunchBuilder&&) noexcept = default;
        LaunchBuilder& operator=(LaunchBuilder&&) noexcept = default;
        ~LaunchBuilder() noexcept {
            if (m_task.m_owner.m_coroHandle) {
                m_task.m_owner.m_coroHandle.promise().tryCancel();
            }
        }

        [[nodiscard]] LaunchBuilder&& launchOn(IExecutor* executor) && noexcept {
            m_executor = executor;
            return std::move(*this);
        }

        [[nodiscard]] LaunchBuilder&& lazyStart() && noexcept {
            m_startMode = StartMode::Lazy;
            return std::move(*this);
        }

        [[nodiscard]] IExecutor* executor() const noexcept {
            return m_executor;
        }

        [[nodiscard]] StartMode startMode() const noexcept {
            return m_startMode;
        }

        [[nodiscard]] Task<T> takeTask() && noexcept {
            return std::move(m_task);
        }

    private:
        Task<T> m_task;
        IExecutor* m_executor{};
        StartMode m_startMode{StartMode::Eager};

        template<typename>
        friend class UniqueTask;
        template<typename>
        friend class SharedTask;
    };

    template<typename T>
    class UniqueTask {
    public:
        UniqueTask() noexcept = default;
        UniqueTask(LaunchBuilder<T>&& builder) noexcept
            : m_owner(std::move(builder.m_task.m_owner)) {}
        UniqueTask(UniqueTask const&) = delete;
        UniqueTask& operator=(UniqueTask const&) = delete;
        UniqueTask(UniqueTask&&) noexcept = default;
        UniqueTask& operator=(UniqueTask&&) noexcept = default;
        UniqueTask& operator=(LaunchBuilder<T>&& builder) noexcept {
            m_owner = std::move(builder.m_task.m_owner);
            return *this;
        }

        [[nodiscard]] Error error() const noexcept {
            return m_owner.error();
        }

        [[nodiscard]] bool hasHandle() const noexcept {
            return m_owner.hasHandle();
        }

        void cancel() noexcept {
            if (m_owner.m_coroHandle) m_owner.m_coroHandle.promise().tryCancel();
        }

        [[nodiscard]] detail::CoroutineNode* node() const noexcept {
            return m_owner.m_coroHandle
                ? m_owner.m_coroHandle.promise().node()
                : nullptr;
        }

        SharedTask<T> makeShared() && noexcept;

    private:
        explicit UniqueTask(detail::TaskOwner<T>&& owner) noexcept
            : m_owner(std::move(owner)) {}

        explicit UniqueTask(typename Task<T>::HandleType handle) noexcept
            : m_owner(handle) {}

        explicit UniqueTask(Error error) noexcept
            : m_owner(error) {}

        detail::TaskOwner<T> m_owner;

        template<typename>
        friend class TaskControlBlock;
        template<typename>
        friend class SharedTask;
        template<typename>
        friend class UniqueTaskAwaiter;
        template<typename>
        friend class UniqueTaskResult;
    };

    template<typename T>
    class SharedTask {
    public:
        SharedTask() noexcept = default;
        SharedTask(LaunchBuilder<T>&& builder) noexcept {
            if (prepareWaiters(builder.m_task.m_owner)) {
                m_owner = std::move(builder.m_task.m_owner);
            }
            else {
                m_owner = detail::TaskOwner<T>{Error::allocation_failure};
            }
        }
        SharedTask(SharedTask const& other) noexcept
            : m_owner(other.m_owner, typename detail::TaskOwner<T>::CopyTag{}) {}
        SharedTask& operator=(SharedTask const& other) noexcept {
            if (this != &other) m_owner.assignCopy(other.m_owner);
            return *this;
        }
        SharedTask(SharedTask&&) noexcept = default;
        SharedTask& operator=(SharedTask&&) noexcept = default;
        SharedTask& operator=(LaunchBuilder<T>&& builder) noexcept {
            if (prepareWaiters(builder.m_task.m_owner)) {
                m_owner = std::move(builder.m_task.m_owner);
            }
            else {
                m_owner = detail::TaskOwner<T>{Error::allocation_failure};
            }
            return *this;
        }

        explicit SharedTask(UniqueTask<T>&& task) noexcept {
            if (prepareWaiters(task.m_owner)) {
                m_owner = std::move(task.m_owner);
            }
            else {
                m_owner = detail::TaskOwner<T>{Error::allocation_failure};
            }
        }

        [[nodiscard]] Error error() const noexcept {
            return m_owner.error();
        }

        [[nodiscard]] bool hasHandle() const noexcept {
            return m_owner.hasHandle();
        }

        void detach() noexcept {
            m_owner.detach();
        }

    private:
        [[nodiscard]] bool prepareWaiters(detail::TaskOwner<T> const& owner) noexcept {
            return !owner.m_coroHandle ||
                owner.m_coroHandle.promise().prepareSharedWaiters();
        }

        detail::TaskOwner<T> m_owner;

        template<typename>
        friend class SharedTaskAwaiter;
        template<typename>
        friend class SharedTaskResult;
    };

    template<typename T>
    SharedTask<T> UniqueTask<T>::makeShared() && noexcept {
        return SharedTask<T>{std::move(*this)};
    }

    template<typename T>
    class SharedTaskResult {
    public:
        SharedTaskResult(SharedTaskResult const&) noexcept = default;
        SharedTaskResult& operator=(SharedTaskResult const&) noexcept = default;
        SharedTaskResult(SharedTaskResult&&) noexcept = default;
        SharedTaskResult& operator=(SharedTaskResult&&) noexcept = default;

        [[nodiscard]] T const& operator*() const noexcept {
            return m_task.m_owner.m_coroHandle.promise().value();
        }

        [[nodiscard]] T const* operator->() const noexcept {
            return &**this;
        }

    private:
        explicit SharedTaskResult(SharedTask<T>&& task) noexcept
            : m_task(std::move(task)) {}

        SharedTask<T> m_task;

        template<typename>
        friend class SharedTaskAwaiter;
    };

    template<typename T>
    class UniqueTaskResult {
    public:
        UniqueTaskResult(UniqueTaskResult const&) = delete;
        UniqueTaskResult& operator=(UniqueTaskResult const&) = delete;
        UniqueTaskResult(UniqueTaskResult&&) noexcept = default;
        UniqueTaskResult& operator=(UniqueTaskResult&&) noexcept = default;

        [[nodiscard]] T const& operator*() const noexcept {
            return m_task.m_owner.m_coroHandle.promise().value();
        }

        [[nodiscard]] T const* operator->() const noexcept {
            return &**this;
        }

    private:
        explicit UniqueTaskResult(UniqueTask<T>&& task) noexcept
            : m_task(std::move(task)) {}

        UniqueTask<T> m_task;

        template<typename>
        friend class UniqueTaskAwaiter;
    };

    template<>
    class UniqueTaskResult<void> {
    public:
        UniqueTaskResult(UniqueTaskResult const&) = delete;
        UniqueTaskResult& operator=(UniqueTaskResult const&) = delete;
        UniqueTaskResult(UniqueTaskResult&&) noexcept = default;
        UniqueTaskResult& operator=(UniqueTaskResult&&) noexcept = default;

    private:
        explicit UniqueTaskResult(UniqueTask<void>&& task) noexcept
            : m_task(std::move(task)) {}

        UniqueTask<void> m_task;

        template<typename>
        friend class UniqueTaskAwaiter;
    };

    template<>
    class SharedTaskResult<void> {
    public:
        SharedTaskResult(SharedTaskResult const&) noexcept = default;
        SharedTaskResult& operator=(SharedTaskResult const&) noexcept = default;
        SharedTaskResult(SharedTaskResult&&) noexcept = default;
        SharedTaskResult& operator=(SharedTaskResult&&) noexcept = default;

    private:
        explicit SharedTaskResult(SharedTask<void>&& task) noexcept
            : m_task(std::move(task)) {}

        SharedTask<void> m_task;

        template<typename>
        friend class SharedTaskAwaiter;
    };

    template<typename T>
    class SharedTaskAwaiter {
    public:
        SharedTaskAwaiter(SharedTask<T> task, TaskControlBlockBase& awaitingTask) noexcept
            : m_task(std::move(task)),
              m_awaitingTask(&awaitingTask) {}

        SharedTaskAwaiter(SharedTaskAwaiter const&) = delete;
        SharedTaskAwaiter& operator=(SharedTaskAwaiter const&) = delete;
        SharedTaskAwaiter(SharedTaskAwaiter&&) noexcept = default;
        SharedTaskAwaiter& operator=(SharedTaskAwaiter&&) noexcept = default;

        [[nodiscard]] bool await_ready() const noexcept {
            return !m_task.hasHandle() || m_awaitingTask->isCancelled() || isCompleted();
        }

        template<typename Promise>
        [[nodiscard]] bool await_suspend(std::coroutine_handle<Promise>) noexcept {
            if (!m_task.hasHandle()) std::terminate();
            auto& awaitedPromise = m_task.m_owner.m_coroHandle.promise();
            auto* waiterStack = m_awaitingTask->node();
            if (!waiterStack) std::terminate();
            m_waitNode = detail::WaitNode::create(*waiterStack);
            if (!m_waitNode) {
                m_allocationFailed = true;
                return false;
            }
            auto producer = m_waitNode.acquireProducer();
            if (!producer) std::terminate();

            return m_awaitingTask->trySuspend(
                [this]() noexcept { return isCompleted(); },
                [this, &awaitedPromise, &producer](
                    detail::CoroutineNode*) noexcept {
                    m_waitNode.attachWaitReference();
                    if (!awaitedPromise.tryBeginWaiterRegistration()) {
                        static_cast<void>(producer.tryNotify());
                        return;
                    }

                    auto* const node = producer.release();
                    auto& queue = *std::get<
                        std::unique_ptr<moodycamel::ConcurrentQueue<IWaitNode*>>>(
                        awaitedPromise.m_waitersVar);
                    if (!queue.enqueue(static_cast<IWaitNode*>(node))) {
                        auto failedProducer =
                            detail::WaitNode::ProducerRef::adopt(node);
                        failedProducer.notifyClosed();
                    }
                    awaitedPromise.endWaiterRegistration();
                });
        }

        [[nodiscard]] std::expected<SharedTaskResult<T>, TaskStatus> await_resume() {
            if (m_allocationFailed ||
                m_waitNode.isClosed() ||
                (!m_task.hasHandle() && m_task.error() == Error::allocation_failure)) {
                return std::unexpected{TaskStatus::allocation_failure};
            }
            if (!m_task.hasHandle()) std::terminate();
            if (m_awaitingTask->isCancelled()) {
                return std::unexpected{TaskStatus::cancelled};
            }

            auto& promise = m_task.m_owner.m_coroHandle.promise();
            if (!isCompleted()) std::terminate();
            if (promise.isCancelled()) {
                return std::unexpected{TaskStatus::cancelled};
            }
            return SharedTaskResult<T>{std::move(m_task)};
        }

        void cancel() noexcept {
            if (m_task.m_owner.m_coroHandle) {
                static_cast<void>(
                    m_task.m_owner.m_coroHandle.promise().tryCancel());
            }
        }

    private:
        [[nodiscard]] bool isCompleted() const noexcept {
            const auto handle = m_task.m_owner.m_coroHandle;
            return handle &&
                StateWord{handle.promise().node()->m_state.load(
                    std::memory_order_acquire)}.executionState() ==
                    ExecutionState::Completed;
        }

        SharedTask<T> m_task;
        TaskControlBlockBase* m_awaitingTask{};
        typename detail::WaitNode::AwaiterRef m_waitNode;
        bool m_allocationFailed{};
    };

    template<typename T>
    class UniqueTaskAwaiter {
    public:
        UniqueTaskAwaiter(UniqueTask<T>&& task, TaskControlBlockBase& awaitingTask) noexcept
            : m_task(std::move(task)),
              m_awaitingTask(&awaitingTask) {}

        UniqueTaskAwaiter(UniqueTaskAwaiter const&) = delete;
        UniqueTaskAwaiter& operator=(UniqueTaskAwaiter const&) = delete;
        UniqueTaskAwaiter(UniqueTaskAwaiter&&) noexcept = default;
        UniqueTaskAwaiter& operator=(UniqueTaskAwaiter&&) noexcept = default;

        [[nodiscard]] bool await_ready() const noexcept {
            return !m_task.hasHandle() || m_awaitingTask->isCancelled() || isCompleted();
        }

        template<typename Promise>
        [[nodiscard]] bool await_suspend(std::coroutine_handle<Promise>) noexcept {
            if (!m_task.hasHandle()) std::terminate();
            auto& awaitedPromise = m_task.m_owner.m_coroHandle.promise();
            auto* waiterStack = m_awaitingTask->node();
            if (!waiterStack) std::terminate();
            m_waitNode = detail::WaitNode::create(*waiterStack);
            if (!m_waitNode) {
                m_allocationFailed = true;
                return false;
            }
            auto producer = m_waitNode.acquireProducer();
            if (!producer) std::terminate();

            return m_awaitingTask->trySuspend(
                [this]() noexcept { return isCompleted(); },
                [this, &awaitedPromise, &producer](
                    detail::CoroutineNode*) noexcept {
                    m_waitNode.attachWaitReference();
                    if (!awaitedPromise.tryBeginWaiterRegistration()) {
                        static_cast<void>(producer.tryNotify());
                        return;
                    }

                    awaitedPromise.m_waitersVar =
                        static_cast<IWaitNode*>(producer.get());
                    static_cast<void>(producer.release());
                    awaitedPromise.endWaiterRegistration();
                });
        }

        [[nodiscard]] std::expected<UniqueTaskResult<T>, TaskStatus> await_resume() {
            if (m_allocationFailed ||
                (!m_task.hasHandle() && m_task.error() == Error::allocation_failure)) {
                return std::unexpected{TaskStatus::allocation_failure};
            }
            if (!m_task.hasHandle()) std::terminate();
            if (m_awaitingTask->isCancelled()) {
                return std::unexpected{TaskStatus::cancelled};
            }

            auto& promise = m_task.m_owner.m_coroHandle.promise();
            if (!isCompleted()) std::terminate();
            if (promise.isCancelled()) {
                return std::unexpected{TaskStatus::cancelled};
            }
            return UniqueTaskResult<T>{std::move(m_task)};
        }

        void cancel() noexcept {
            if (m_task.m_owner.m_coroHandle) {
                static_cast<void>(
                    m_task.m_owner.m_coroHandle.promise().tryCancel());
            }
        }

    private:
        [[nodiscard]] bool isCompleted() const noexcept {
            const auto handle = m_task.m_owner.m_coroHandle;
            return handle &&
                StateWord{handle.promise().node()->m_state.load(
                    std::memory_order_acquire)}.executionState() ==
                    ExecutionState::Completed;
        }

        UniqueTask<T> m_task;
        TaskControlBlockBase* m_awaitingTask{};
        typename detail::WaitNode::AwaiterRef m_waitNode;
        bool m_allocationFailed{};
    };

    template<typename Awaitable>
    class AwaiterBuilder {
    public:
        explicit AwaiterBuilder(Awaitable awaitable) noexcept
            : m_awaitable(std::move(awaitable)) {}

        AwaiterBuilder(AwaiterBuilder const&) = delete;
        AwaiterBuilder& operator=(AwaiterBuilder const&) = delete;
        AwaiterBuilder(AwaiterBuilder&&) noexcept = default;
        AwaiterBuilder& operator=(AwaiterBuilder&&) noexcept = default;

        [[nodiscard]] AwaiterBuilder&& resumeOn(IExecutor* executor) && noexcept {
            m_executor = executor;
            return std::move(*this);
        }

        [[nodiscard]] AwaiterBuilder&& timeout(
            std::chrono::milliseconds duration) && noexcept {
            m_timeout = duration;
            return std::move(*this);
        }

        [[nodiscard]] Awaitable takeAwaitable() && noexcept {
            return std::move(m_awaitable);
        }

        [[nodiscard]] IExecutor* executor() const noexcept {
            return m_executor;
        }

        [[nodiscard]] std::optional<std::chrono::milliseconds> timeout() const noexcept {
            return m_timeout;
        }

    private:
        Awaitable m_awaitable;
        IExecutor* m_executor{};
        std::optional<std::chrono::milliseconds> m_timeout;

        template<typename>
        friend class TaskControlBlock;
    };

    template<typename Awaitable>
    [[nodiscard]] auto withTimeout(
        Awaitable&& awaitable,
        std::chrono::milliseconds duration) {
        using StoredAwaitable = std::remove_cvref_t<Awaitable>;
        return std::move(AwaiterBuilder<StoredAwaitable>{
            std::forward<Awaitable>(awaitable)}).timeout(duration);
    }

    template<typename Awaiter>
    class ResumeOnAwaiter {
    public:
        ResumeOnAwaiter(
            Awaiter&& awaiter,
            IExecutor* executor,
            TaskControlBlockBase& awaitingTask) noexcept
            : m_awaiter(std::move(awaiter)),
              m_executor(executor),
              m_awaitingTask(&awaitingTask) {}

        ResumeOnAwaiter(ResumeOnAwaiter const&) = delete;
        ResumeOnAwaiter& operator=(ResumeOnAwaiter const&) = delete;
        ResumeOnAwaiter(ResumeOnAwaiter&&) noexcept = default;
        ResumeOnAwaiter& operator=(ResumeOnAwaiter&&) noexcept = default;

        [[nodiscard]] bool await_ready() noexcept {
            if (m_executor &&
                m_executor != IExecutor::getThreadPinnedExecutor()) {
                m_switchExecutor = true;
                return false;
            }
            return m_awaiter.await_ready();
        }

        template<typename Promise>
        [[nodiscard]] auto await_suspend(
            std::coroutine_handle<Promise> coroutine) {
            using AwaitSuspendResult =
                decltype(m_awaiter.await_suspend(coroutine));
            if constexpr (std::is_same_v<AwaitSuspendResult, bool>) {
                if (!m_switchExecutor) {
                    return m_awaiter.await_suspend(coroutine);
                }

                auto* stack = m_awaitingTask->node();
                if (!stack || !m_executor) std::terminate();
                m_awaitingTask->setExecutor(m_executor);

                if (m_awaiter.await_suspend(coroutine)) {
                    return true;
                }

                const auto result = m_executor->execute(coroutine);
                if (!result.has_value()) {
                    detail::resumeCoroutine(
                        detail::makeCoroutineWorkItem(coroutine));
                }
                return true;
            } else if constexpr (
                std::is_convertible_v<AwaitSuspendResult, std::coroutine_handle<>>) {
                auto const continuation = m_awaiter.await_suspend(coroutine);
                if (!m_switchExecutor) {
                    return continuation;
                }

                auto* stack = m_awaitingTask->node();
                if (!stack || !m_executor) std::terminate();
                m_awaitingTask->setExecutor(m_executor);
                if (continuation) {
                    const auto result = m_executor->execute(continuation);
                    if (!result.has_value()) {
                        detail::resumeCoroutine(
                            detail::makeCoroutineWorkItem(continuation));
                    }
                }
                return std::coroutine_handle<>{std::noop_coroutine()};
            } else {
                static_assert(
                    std::is_void_v<AwaitSuspendResult>,
                    "Unsupported await_suspend return type");
                m_awaiter.await_suspend(coroutine);
                if (m_switchExecutor) {
                    auto* stack = m_awaitingTask->node();
                    if (!stack || !m_executor) std::terminate();
                    m_awaitingTask->setExecutor(m_executor);
                    const auto result = m_executor->execute(coroutine);
                    if (!result.has_value()) {
                        detail::resumeCoroutine(
                            detail::makeCoroutineWorkItem(coroutine));
                    }
                }
            }
        }

        void cancel() noexcept {
            if constexpr (requires { m_awaiter.cancel(); }) {
                m_awaiter.cancel();
            }
        }

        [[nodiscard]] decltype(auto) await_resume()
            noexcept(noexcept(m_awaiter.await_resume())) {
            return m_awaiter.await_resume();
        }

    private:
        Awaiter m_awaiter;
        IExecutor* m_executor{};
        TaskControlBlockBase* m_awaitingTask{};
        bool m_switchExecutor{};
    };

    template<typename Awaiter>
    class TimeoutAwaiter {
    public:
        TimeoutAwaiter(
            Awaiter&& awaiter,
            IAsyncRuntime* runtime,
            std::optional<std::chrono::milliseconds> duration,
            TaskControlBlockBase* awaitingTask) noexcept
            : m_awaiter{std::move(awaiter)},
              m_runtime{runtime},
              m_duration{duration},
              m_awaitingTask{awaitingTask} {}

        TimeoutAwaiter(TimeoutAwaiter const&) = delete;
        TimeoutAwaiter& operator=(TimeoutAwaiter const&) = delete;
        TimeoutAwaiter(TimeoutAwaiter&& other) noexcept
            : m_awaiter{std::move(other.m_awaiter)},
              m_runtime{other.m_runtime},
              m_duration{other.m_duration},
              m_awaitingTask{other.m_awaitingTask},
              m_timer{std::move(other.m_timer)},
              m_completionState{other.m_completionState.load(
                  std::memory_order_acquire)},
              m_timerError{other.m_timerError} {}
        TimeoutAwaiter& operator=(TimeoutAwaiter&&) = delete;

        [[nodiscard]] bool await_ready() noexcept {
            return m_awaiter.await_ready();
        }

        template<typename Promise>
        [[nodiscard]] decltype(auto) await_suspend(
            std::coroutine_handle<Promise> coroutine) {
            using AwaitSuspendResult =
                decltype(m_awaiter.await_suspend(coroutine));
            if constexpr (std::is_void_v<AwaitSuspendResult>) {
                m_awaiter.await_suspend(coroutine);
                scheduleTimer();
            } else {
                auto result = m_awaiter.await_suspend(coroutine);
                bool const suspended = [&] {
                    if constexpr (std::is_same_v<AwaitSuspendResult, bool>) {
                        return result;
                    } else {
                        std::coroutine_handle<> const continuation{result};
                        return continuation
                            && continuation.address() != coroutine.address();
                    }
                }();
                if (suspended) {
                    scheduleTimer();
                }
                return result;
            }
        }

        [[nodiscard]] auto await_resume() {
            using Result = decltype(m_awaiter.await_resume());
            auto const timedOut = claimCompletion();
            if constexpr (std::is_void_v<Result>) {
                m_awaiter.await_resume();
                cancelTimer();
            } else {
                auto result = m_awaiter.await_resume();
                cancelTimer();
                if constexpr (requires { typename Result::error_type; }) {
                    if (timedOut) {
                        return makeFailure<Result>(true, Error::no_error);
                    }
                    if (m_timerError != Error::no_error) {
                        return makeFailure<Result>(false, m_timerError);
                    }
                }
                return result;
            }
        }

    private:
        void scheduleTimer() noexcept {
            if (m_duration) {
                if (*m_duration < std::chrono::milliseconds::zero()) {
                    m_timerError = Error::invalid_argument;
                } else {
                    if (m_runtime == nullptr) {
                        m_timerError = Error::executor_unavailable;
                    } else {
                        try {
                            auto contextLifetime =
                                IntrusivePtr<TimeoutFrameLifetime>::make(
                                    m_awaitingTask);
                            if (!contextLifetime->valid()) {
                                m_timerError = Error::executor_stopped;
                            } else {
                                auto contextRef =
                                    contextLifetime.tryGetStrongRef();
                                if (!contextRef) {
                                    m_timerError = Error::executor_stopped;
                                } else {
                                    auto timer = m_runtime->setTimer(
                                        *m_duration,
                                        &TimeoutAwaiter::onTimeout,
                                        this,
                                        std::move(*contextRef));
                                    if (timer) {
                                        m_timer = std::move(*timer);
                                    } else {
                                        m_timerError = timer.error();
                                    }
                                }
                            }
                        } catch (std::bad_alloc const&) {
                            m_timerError = Error::allocation_failure;
                        }
                    }
                }
            }
        }

        class TimeoutFrameLifetime final : public IntrusiveRefCounted {
        public:
            explicit TimeoutFrameLifetime(
                TaskControlBlockBase* awaitingTask) noexcept
                : m_awaitingTask{awaitingTask},
                  m_valid{m_awaitingTask != nullptr
                      && m_awaitingTask->tryAcquireReference()} {}

            ~TimeoutFrameLifetime() override {
                if (m_valid) {
                    m_awaitingTask->releaseReference();
                }
            }

            [[nodiscard]] bool valid() const noexcept {
                return m_valid;
            }

        private:
            TaskControlBlockBase* m_awaitingTask{};
            bool m_valid{};
        };

        enum class CompletionState : std::uint8_t {
            armed,
            timeoutCallback,
            timedOut,
            completed
        };

        void cancelTimer() noexcept {
            if (m_timer) {
                m_timer->cancel();
                m_timer.reset();
            }
        }

        static void onTimeout(void* context) noexcept {
            auto& self = *static_cast<TimeoutAwaiter*>(context);
            CompletionState expected = CompletionState::armed;
            if (!self.m_completionState.compare_exchange_strong(
                    expected,
                    CompletionState::timeoutCallback,
                    std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                return;
            }
            if constexpr (requires { self.m_awaiter.cancel(); }) {
                self.m_awaiter.cancel();
            }
            self.m_completionState.store(
                CompletionState::timedOut, std::memory_order_release);
        }

        [[nodiscard]] bool claimCompletion() noexcept {
            CompletionState expected = CompletionState::armed;
            if (m_completionState.compare_exchange_strong(
                    expected,
                    CompletionState::completed,
                    std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                return false;
            }
            while (expected == CompletionState::timeoutCallback) {
                expected = m_completionState.load(std::memory_order_acquire);
            }
            return expected == CompletionState::timedOut;
        }

        template<typename Result>
        [[nodiscard]] static Result makeFailure(
            bool timedOut,
            Error error) {
            using ErrorType = Result::error_type;
            if constexpr (std::is_same_v<ErrorType, TaskStatus>) {
                return std::unexpected(
                    timedOut
                        ? TaskStatus::timeout
                        : (error == Error::allocation_failure
                            ? TaskStatus::allocation_failure
                            : TaskStatus::timeout_unavailable));
            } else if constexpr (
                std::is_same_v<ErrorType, RuntimeResultCode>) {
                return std::unexpected(
                    timedOut
                        ? RuntimeResultCode::wait_timeout
                        : (error == Error::allocation_failure
                            ? RuntimeResultCode::allocation_failure
                            : RuntimeResultCode::runtime_stopped));
            } else {
                static_assert(
                    std::is_same_v<ErrorType, TaskStatus>
                        || std::is_same_v<ErrorType, RuntimeResultCode>,
                    "Timed awaiters must return std::expected with a supported error type");
            }
        }

        Awaiter m_awaiter;
        IAsyncRuntime* m_runtime{};
        std::optional<std::chrono::milliseconds> m_duration;
        TaskControlBlockBase* m_awaitingTask{};
        IntrusivePtr<IAsyncRuntimeTimer> m_timer;
        std::atomic<CompletionState> m_completionState{
            CompletionState::armed};
        Error m_timerError{Error::no_error};
    };

    template<typename T>
    class TaskAwaiter {
    public:
        TaskAwaiter(Task<T>&& task, TaskControlBlockBase& awaitingTask) noexcept
            : m_owner(std::move(task.m_owner)),
              m_awaitingTask(&awaitingTask) {}

        TaskAwaiter(TaskAwaiter const&) = delete;
        TaskAwaiter& operator=(TaskAwaiter const&) = delete;

        TaskAwaiter(TaskAwaiter&& other) noexcept
            : m_owner(std::move(other.m_owner)),
              m_awaitingTask(other.m_awaitingTask),
              m_cancelledBeforeStart(other.m_cancelledBeforeStart) {}

        TaskAwaiter& operator=(TaskAwaiter&& other) noexcept {
            if (this != &other) {
                m_owner = std::move(other.m_owner);
                m_awaitingTask = other.m_awaitingTask;
                m_cancelledBeforeStart = other.m_cancelledBeforeStart;
            }
            return *this;
        }

        ~TaskAwaiter() = default;

        [[nodiscard]] bool await_ready() const noexcept {
            m_cancelledBeforeStart = m_awaitingTask->isCancelled();
            return m_cancelledBeforeStart;
        }

        [[nodiscard]] std::coroutine_handle<> await_suspend(
            std::coroutine_handle<> awaitingCoroutine) noexcept {
            if (!m_owner.m_coroHandle) std::terminate();
            if (m_awaitingTask->isCancelled()) {
                m_cancelledBeforeStart = true;
                return awaitingCoroutine;
            }
            auto& childPromise = m_owner.m_coroHandle.promise();
            m_awaitingTask->activateSymmetricChild(
                childPromise, std::coroutine_handle<>::from_address(
                    m_owner.m_coroHandle.address()));
            childPromise.setExecutor(
                m_awaitingTask->node()->m_pExecutor);
            childPromise.setAsyncRuntime(m_awaitingTask->asyncRuntime());
            m_owner.m_coroHandle.promise().m_waitersVar = awaitingCoroutine;
            return m_owner.m_coroHandle;
        }

        [[nodiscard]] std::expected<T, TaskStatus> await_resume() {
            if (m_cancelledBeforeStart) {
                return std::unexpected{TaskStatus::cancelled};
            }
            if (!m_owner.m_coroHandle) std::terminate();

            auto& promise = m_owner.m_coroHandle.promise();
            if (m_awaitingTask->isCancelled()) {
                return std::unexpected{TaskStatus::cancelled};
            }
            if (promise.isCancelled()) {
                return std::unexpected{TaskStatus::cancelled};
            }
            if constexpr (std::is_void_v<T>) {
                static_cast<TaskReturnValue<T>&>(promise).takeValue();
                return {};
            }
            else {
                return std::expected<T, TaskStatus>{
                    std::in_place, static_cast<TaskReturnValue<T>&>(promise).takeValue()};
            }
        }

    private:
        detail::TaskOwner<T> m_owner;
        TaskControlBlockBase* m_awaitingTask{};
        mutable bool m_cancelledBeforeStart{};
    };

    template<typename T>
    class TaskReturnValue {
    public:
        void return_value(T&& value);
        void return_value(T const& value);
        [[nodiscard]] T takeValue() {
            return std::move(*m_valueOpt);
        }
        [[nodiscard]] T const& value() const noexcept {
            assert(m_valueOpt.has_value());
            return *m_valueOpt;
        }

    protected:
        std::optional<T> m_valueOpt;
    };

    template<>
    class TaskReturnValue<void> {
    public:
        void return_void();
        void takeValue() const noexcept {}
    };

    template<typename T>
    class TaskControlBlock : public TaskControlBlockBase, public TaskReturnValue<T> {
    public:
        class InitialAwaiter {
        public:
            [[nodiscard]] bool await_ready() const noexcept {
                return false;
            }

            void await_suspend(std::coroutine_handle<TaskControlBlock> coroutine) noexcept {
                m_promise = &coroutine.promise();
            }

            void await_resume() const noexcept {
                const bool started = m_promise->onStarted();
                assert(started);
            }

        private:
            TaskControlBlock* m_promise{};
        };

        struct FinalAwaiter {
            [[nodiscard]] bool await_ready() const noexcept {
                return false;
            }

            [[nodiscard]] std::coroutine_handle<> await_suspend(
                std::coroutine_handle<TaskControlBlock> coroutine) const noexcept {
                auto& promise = coroutine.promise();
                const bool drainWaiters = promise.closeWaiterRegistrations();
                std::coroutine_handle<> continuation = std::noop_coroutine();
                if (drainWaiters) {
                    continuation = std::visit([]<typename U>(U& waiters) -> std::coroutine_handle<> {
                        using WaitersType = std::remove_cvref_t<U>;

                        if constexpr (std::is_same_v<WaitersType, std::coroutine_handle<>>) {
                            return waiters ? waiters : std::noop_coroutine();
                        }
                        else if constexpr (std::is_same_v<WaitersType, IWaitNode*>) {
                            auto* waiter = std::exchange(waiters, nullptr);
                            if (waiter) {
                                auto producer = detail::WaitNode::ProducerRef::adopt(
                                    static_cast<detail::WaitNode*>(waiter));
                                static_cast<void>(producer.tryNotify());
                            }
                            return std::noop_coroutine();
                        }
                        else {
                            IWaitNode* waiter = nullptr;
                            while (waiters && waiters->try_dequeue(waiter)) {
                                if (waiter) {
                                    auto producer = detail::WaitNode::ProducerRef::adopt(
                                        static_cast<detail::WaitNode*>(waiter));
                                    static_cast<void>(producer.tryNotify());
                                }
                            }
                            return std::noop_coroutine();
                        }
                    }, promise.m_waitersVar);
                }

                if (!promise.isChainRoot()) {
                    promise.restoreSymmetricParent();
                }
                promise.node()->notifyCompletion();
                promise.terminateTask();
                return continuation;
            }

            void await_resume() const noexcept {}
        };

        template<typename... TArgs>
        explicit TaskControlBlock(TArgs&&...) noexcept
            : TaskControlBlockBase{} {}

        template<typename... TArgs>
        static void* operator new(std::size_t size, TArgs&&...) noexcept {
            return detail::CoroutineNode::allocateForCoroutine(
                size, alignof(std::max_align_t));
        }

        template<typename... TArgs>
        static void* operator new(
            std::size_t size,
            std::align_val_t alignment,
            TArgs&&...) noexcept {
            return detail::CoroutineNode::allocateForCoroutine(size, alignment);
        }

        template<typename... TArgs>
        static void operator delete(void* ptr, TArgs&&...) noexcept {
            detail::CoroutineNode::deallocateCoroutineFrame(ptr);
        }

        template<typename... TArgs>
        static void operator delete(
            void* ptr,
            std::align_val_t,
            TArgs&&...) noexcept {
            detail::CoroutineNode::deallocateCoroutineFrame(ptr);
        }

        void operator delete(void* ptr) noexcept {
            detail::CoroutineNode::deallocateCoroutineFrame(ptr);
        }

        void operator delete(void* ptr, std::size_t) noexcept {
            detail::CoroutineNode::deallocateCoroutineFrame(ptr);
        }

        void operator delete(void* ptr, std::align_val_t) noexcept {
            detail::CoroutineNode::deallocateCoroutineFrame(ptr);
        }

        void operator delete(void* ptr, std::size_t, std::align_val_t) noexcept {
            detail::CoroutineNode::deallocateCoroutineFrame(ptr);
        }

        Task<T> get_return_object() noexcept {
            using HandleType = std::coroutine_handle<TaskControlBlock<T>>;
            const HandleType handle = HandleType::from_promise(*this);
            this->bindCoroutineNode(
                detail::CoroutineNode::nodeForFrame(handle.address()),
                std::coroutine_handle<>::from_address(handle.address()));
            return Task<T>{handle};
        }

        static Task<T> get_return_object_on_allocation_failure() noexcept {
            std::terminate();
        }

        InitialAwaiter initial_suspend() noexcept {
            return {};
        }

        FinalAwaiter final_suspend() const noexcept {
            return {};
        }

        template<typename U>
        TaskAwaiter<U> await_transform(Task<U>&& childTask) noexcept {
            return TaskAwaiter<U>{std::move(childTask), *this};
        }

        template<typename U>
        UniqueTaskAwaiter<U> await_transform(UniqueTask<U>&& task) noexcept {
            return UniqueTaskAwaiter<U>{std::move(task), *this};
        }

        template<typename U>
        SharedTaskAwaiter<U> await_transform(SharedTask<U> task) noexcept {
            return SharedTaskAwaiter<U>{std::move(task), *this};
        }

        template<typename Awaitable>
        auto await_transform(AwaiterBuilder<Awaitable>&& builder) {
            IExecutor* const executor = builder.executor();
            auto const timeout = builder.timeout();
            auto awaiter = await_transform(
                std::move(builder).takeAwaitable());
            auto resumed = ResumeOnAwaiter<decltype(awaiter)>{
                std::move(awaiter), executor, *this};
            return detail::makeAwaiterWrapper(
                TimeoutAwaiter<decltype(resumed)>{
                    std::move(resumed),
                    m_asyncRuntimePtr,
                    timeout,
                    this});
        }

        template<typename Awaitable>
        auto await_transform(Awaitable&& awaitable) {
            return detail::makeAwaiterWrapper(
                std::forward<Awaitable>(awaitable));
        }

        void unhandled_exception() noexcept {
            std::terminate();
        }

    private:
        friend class TaskReturnValue<T>;
        template<typename>
        friend class TaskAwaiter;
        template<typename>
        friend class UniqueTaskAwaiter;
        template<typename>
        friend class SharedTaskAwaiter;
        template<typename>
        friend class SharedTask;

        void complete() noexcept {
            this->onCompleted();
        }

        std::variant<
            std::coroutine_handle<>,
            IWaitNode*,
            std::unique_ptr<moodycamel::ConcurrentQueue<IWaitNode*>>
        > m_waitersVar;
        static constexpr uint32_t WAITER_GATE_CLOSED = 0x80000000U;
        static constexpr uint32_t WAITER_GATE_COUNT_MASK = ~WAITER_GATE_CLOSED;
        std::atomic<uint32_t> m_waiterGate{};
    private:
        [[nodiscard]] bool prepareSharedWaiters() noexcept {
            if (std::holds_alternative<
                std::unique_ptr<moodycamel::ConcurrentQueue<IWaitNode*>>>(
                    m_waitersVar)) {
                return true;
            }
            auto* queue = new (std::nothrow)
                moodycamel::ConcurrentQueue<IWaitNode*>{};
            if (!queue) return false;
            m_waitersVar = std::unique_ptr<
                moodycamel::ConcurrentQueue<IWaitNode*>>{queue};
            return true;
        }

        [[nodiscard]] bool tryBeginWaiterRegistration() noexcept {
            uint32_t current = m_waiterGate.load(std::memory_order_acquire);
            while ((current & WAITER_GATE_CLOSED) == 0) {
                if ((current & WAITER_GATE_COUNT_MASK) == WAITER_GATE_COUNT_MASK) {
                    std::terminate();
                }
                if (m_waiterGate.compare_exchange_weak(
                    current, current + 1,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return true;
                }
            }
            return false;
        }

        void endWaiterRegistration() noexcept {
            const uint32_t previous = m_waiterGate.fetch_sub(
                1, std::memory_order_acq_rel);
            assert((previous & WAITER_GATE_COUNT_MASK) != 0);
            if ((previous & WAITER_GATE_COUNT_MASK) == 1 &&
                (previous & WAITER_GATE_CLOSED) != 0) {
                drainWaiterNodes();
            }
        }

        [[nodiscard]] bool closeWaiterRegistrations() noexcept {
            const uint32_t previous = m_waiterGate.fetch_or(
                WAITER_GATE_CLOSED, std::memory_order_acq_rel);
            return (previous & WAITER_GATE_COUNT_MASK) == 0;
        }

        void drainWaiterNodes() noexcept {
            std::visit([]<typename U>(U& waiters) noexcept {
                using WaitersType = std::remove_cvref_t<U>;
                if constexpr (std::is_same_v<WaitersType, IWaitNode*>) {
                    auto* waiter = std::exchange(waiters, nullptr);
                    if (waiter) {
                        auto producer = detail::WaitNode::ProducerRef::adopt(
                            static_cast<detail::WaitNode*>(waiter));
                        static_cast<void>(producer.tryNotify());
                    }
                }
                else if constexpr (!std::is_same_v<
                    WaitersType, std::coroutine_handle<>>) {
                    IWaitNode* waiter = nullptr;
                    while (waiters && waiters->try_dequeue(waiter)) {
                        if (waiter) {
                            auto producer = detail::WaitNode::ProducerRef::adopt(
                                static_cast<detail::WaitNode*>(waiter));
                            static_cast<void>(producer.tryNotify());
                        }
                    }
                }
            }, m_waitersVar);
        }

    };

    class CoroutineScope::JoinAwaitable {
    public:
        explicit JoinAwaitable(CoroutineScope& scope) noexcept
            : m_scope(&scope) {}

        [[nodiscard]] bool await_ready() const noexcept {
            return false;
        }

        template<typename Promise>
        [[nodiscard]] bool await_suspend(
            std::coroutine_handle<Promise> coroutine) noexcept {
            auto& task = coroutine.promise();
            return task.trySuspend(
                [this]() noexcept {
                    return m_scope->closeWhenEmpty();
                },
                [this](detail::CoroutineNode* waiter) noexcept {
                    m_scope->registerJoinWaiter(waiter);
                });
        }

        void await_resume() const noexcept {}

    private:
        CoroutineScope* m_scope{};
    };

    inline CoroutineScope::JoinAwaitable CoroutineScope::join() noexcept {
        return JoinAwaitable{*this};
    }

    template<typename T>
    Status CoroutineScope::spawn(Task<T>&& task) noexcept {
        if (m_executor == nullptr) {
            return std::unexpected(Error::executor_unavailable);
        }
        auto handle = task.m_owner.m_coroHandle;
        if (!handle) {
            return std::unexpected(task.m_owner.error() == Error::allocation_failure
                ? Error::allocation_failure
                : Error::invalid_coroutine_handle);
        }

        auto& promise = handle.promise();
        if (!promise.tryAcquireReference()) {
            return std::unexpected(Error::invalid_coroutine_handle);
        }
        if (!promise.tryAcquireTask()) {
            promise.releaseReference();
            return std::unexpected(Error::invalid_coroutine_handle);
        }
        if (!tryAttachChild()) {
            promise.releaseTaskWithoutCancellation();
            promise.releaseReference();
            return std::unexpected(Error::invalid_argument);
        }
        if (!m_children.enqueue(static_cast<TaskControlBlockBase*>(&promise))) {
            detachChild();
            promise.releaseTaskWithoutCancellation();
            promise.releaseReference();
            return std::unexpected(Error::queue_enqueue_failed);
        }

        promise.setExecutor(m_executor);
        promise.setAsyncRuntime(m_runtime);
        promise.setCompletionCallback(this, &CoroutineScope::childCompletionCallback);
        task.m_owner.detach();

        const Status scheduled = m_executor->execute(handle);
        if (!scheduled) {
            detail::resumeCoroutine(
                detail::makeCoroutineWorkItem(
                    std::coroutine_handle<>::from_address(handle.address())));
        }
        return {};
    }

    template<typename T>
    void TaskReturnValue<T>::return_value(T&& value) {
        m_valueOpt.emplace(std::move(value));
        static_cast<TaskControlBlock<T>&>(*this).complete();
    }

    template<typename T>
    void TaskReturnValue<T>::return_value(T const& value) {
        m_valueOpt.emplace(value);
        static_cast<TaskControlBlock<T>&>(*this).complete();
    }

    inline void TaskReturnValue<void>::return_void() {
        static_cast<TaskControlBlock<void>&>(*this).complete();
    }
}

#endif //SHUTTLE_ASYNC_TASK_HPP
