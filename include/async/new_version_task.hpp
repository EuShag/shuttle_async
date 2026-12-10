#ifndef SHUTTLE_ASYNC_NEW_VERSION_TASK_HPP
#define SHUTTLE_ASYNC_NEW_VERSION_TASK_HPP

#include <atomic>
#include <concepts>
#include <coroutine>
#include <optional>
#include <type_traits>
#include <utility>

#include "concurrentqueue.h"
#include "intrusive_ptr.hpp"
#include "task_state.hpp"
#include "coroutine_scope.hpp"

namespace shuttle::async {

    template<typename Provider>
    concept SharedTaskResultProvider = requires(
        Provider const& provider,
        Provider& mutableProvider,
        IWaitNode* waiter) {
        { provider.isReady() } -> std::convertible_to<bool>;
        mutableProvider.addWaiter(waiter);
        mutableProvider.takeResult();
    };

    template<typename Provider>
    concept ExclusiveTaskResultProvider = requires(
        Provider& provider,
        IWaitNode* waiter,
        ConsumeResultToken&& token) {
        { provider.tryAcquireResult() } -> std::same_as<std::optional<ConsumeResultToken>>;
        provider.addWaiter(waiter);
        provider.releaseResult(std::move(token));
        provider.takeResult(std::move(token));
    };

    template<typename T>
    class TaskPromise;

    template<typename T>
    class UniqueTaskPromise;

    template<typename T>
    class SharedTaskPromise;

    template<typename T>
    class Task {
    public:
        using promise_type = TaskPromise<T>;
    };

    template<typename T>
    class UniqueTask {
    public:
        using promise_type = UniqueTaskPromise<T>;
    };

    template<typename T>
    class SharedTask {
    public:
        using promise_type = SharedTaskPromise<T>;
    };

    class TaskWaitNodeData {
    protected:
        TaskWaitNodeData(
            std::coroutine_handle<> coroutine,
            IExecutor* executor) noexcept
            : m_coroutine(coroutine),
              m_executor(executor) {}

        std::coroutine_handle<> m_coroutine{};
        IExecutor* m_executor{};
    };

    class TaskWaitNode : public IWaitNode, protected TaskWaitNodeData {
    public:
        using TaskWaitNodeData::TaskWaitNodeData;
    };

    template<typename T>
    class ResultTaskWaitNode : public IResultWaitNode<T>, protected TaskWaitNodeData {
    public:
        using TaskWaitNodeData::TaskWaitNodeData;
    };

    class TaskPromiseBase {
    public:
        [[nodiscard]] std::suspend_always initial_suspend() const noexcept {
            return {};
        }
        bool onResume();
    };

    class ScopedTaskPromise : public TaskPromiseBase {
    public:
        ScopedTaskPromise();
        bool tryCancel();
        bool tryAcquireRef();
        void releaseRef();
        void terminate();
    private:
        std::atomic_uint64_t m_referenceCount{};
        CoroutineScope* m_parentScope{};
        std::atomic_uint64_t m_executionState{};
    };

    template<typename T>
    class TaskPromise : public TaskPromiseBase {
    public:
        TaskPromise() = default;
    private:
        ScopedTaskPromise* m_rootScopedTask{};
        std::coroutine_handle<> m_callerHandle{};
    };


    template<typename T>
    class UniqueTaskPromise : public ScopedTaskPromise {
    public:
        UniqueTaskPromise() = default;
    private:
        IntrusiveStrongRef<IWaitNode> m_waiter;
    };

    template<typename T>
    class SharedTaskPromise : public ScopedTaskPromise {
    public:
        SharedTaskPromise() = default;

        void releaseTaskRef();
        bool tryAcquireTaskRef();
    private:
        std::atomic_uint64_t m_taskRefCount{};
        moodycamel::ConcurrentQueue<IntrusiveStrongRef<IWaitNode>> m_waiters{};
    };

}

#endif // SHUTTLE_ASYNC_NEW_VERSION_TASK_HPP
