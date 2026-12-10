#ifndef SHUTTLE_ASYNC_TASK_CONTROL_BLOCK_BASE_HPP
#define SHUTTLE_ASYNC_TASK_CONTROL_BLOCK_BASE_HPP

#include <atomic>
#include <cassert>
#include <cstdint>
#include <async/detail/coroutine_node.hpp>
#include <async/error.hpp>
#include <async/i_executor.hpp>
#include <async/task_state.hpp>

namespace shuttle::async {
    class IAsyncRuntime;

    class TaskControlBlockBase {
    public:
        TaskControlBlockBase() noexcept = default;

        bool tryAcquireReference() noexcept;
        void releaseReference() noexcept;
        bool tryAcquireTask() noexcept;
        void releaseTask() noexcept;
        void releaseTaskWithoutCancellation() noexcept;
        void terminateTask() noexcept;
        bool tryCancel() noexcept;
        bool tryResume() noexcept;
        bool onStarted() noexcept;
        bool onResumed() noexcept;
        bool onCompleted() noexcept;
        void bindCoroutineNode(
            detail::CoroutineNode* node,
            std::coroutine_handle<> coroutine) noexcept;
        void activateSymmetricChild(
            TaskControlBlockBase& child,
            std::coroutine_handle<> childCoroutine) noexcept;
        void restoreSymmetricParent() noexcept;
        [[nodiscard]] bool isChainRoot() const noexcept {
            return m_parentCoroutine == nullptr;
        }
        [[nodiscard]] bool isCancelled() const noexcept {
            return StateWord{m_node->m_state.load(std::memory_order_acquire)}
                .cancellationState() == CancellationState::Cancelled;
        }
        [[nodiscard]] detail::CoroutineNode* node() const noexcept {
            return m_node;
        }
        void setExecutor(IExecutor* executor) noexcept {
            m_node->m_pExecutor = executor;
            if (auto* const child =
                    m_activeSymmetricChild.load(std::memory_order_acquire)) {
                child->setExecutor(executor);
            }
        }
        [[nodiscard]] IAsyncRuntime* asyncRuntime() const noexcept {
            return m_asyncRuntimePtr;
        }
        void setAsyncRuntime(IAsyncRuntime* runtime) noexcept {
            m_asyncRuntimePtr = runtime;
        }
        void setCompletionCallback(
            void* context,
            detail::CoroutineNode::CompletionCallback callback) noexcept {
            m_node->setCompletionCallback(context, callback);
        }
        void setResultReleaseCallback(
            void* context,
            detail::CoroutineNode::ResultReleaseCallback callback) noexcept {
            m_node->setResultReleaseCallback(context, callback);
        }

        // Для broadcast каналов, где потоки не конкурируют за объект, а просто ждут сигнала
        // (События, таски, broadcast каналы, файловое чтение)
        template<typename IS_READY_FUNC, typename ADD_TO_WAITER_FUNC>
        bool trySuspend(IS_READY_FUNC&& isValueReadyFunc, ADD_TO_WAITER_FUNC&& addToWaiterFunc) {
            auto releaseResult = []() noexcept {};
            if (!tryRegisterWaiter(isValueReadyFunc, releaseResult, addToWaiterFunc)) {
                if (StateWord{m_node->m_state.load(std::memory_order_acquire)}
                        .executionState() == ExecutionState::Ready) {
                    static_cast<void>(onResumed());
                }
                return false;
            }
            const auto preparation = trySuspendExecution();
            const bool suspended = tryCompleteSuspend(
                isValueReadyFunc, releaseResult, preparation);
            if (!suspended &&
                StateWord{m_node->m_state.load(std::memory_order_acquire)}
                    .executionState() == ExecutionState::Ready) {
                static_cast<void>(onResumed());
            }
            return suspended;
        }

        // Используется для каналов, где значение захватывается из MPMC очереди значений.
        // Если в третьем цикле CAS не удалось перевести в Ready, результат должен быть освобожден через releaseResultFunc().
        // Семафоры, мьютексы, MPMC каналы, очереди значений.
        template<typename TRY_ACQUIRE_RESULT_FUNC, typename RELEASE_RESULT_FUNC, typename ADD_TO_WAITER_FUNC>
        bool trySuspend(
            TRY_ACQUIRE_RESULT_FUNC&& tryAcquireResultFunc,
            RELEASE_RESULT_FUNC&& releaseResultFunc,
            ADD_TO_WAITER_FUNC&& addToWaiterFunc) {
            if (!tryRegisterWaiter(
                    tryAcquireResultFunc, releaseResultFunc, addToWaiterFunc)) {
                if (StateWord{m_node->m_state.load(std::memory_order_acquire)}
                        .executionState() == ExecutionState::Ready) {
                    static_cast<void>(onResumed());
                }
                return false;
            }
            const auto preparation = trySuspendExecution();
            const bool suspended = tryCompleteSuspend(
                tryAcquireResultFunc, releaseResultFunc, preparation);
            if (!suspended &&
                StateWord{m_node->m_state.load(std::memory_order_acquire)}
                    .executionState() == ExecutionState::Ready) {
                static_cast<void>(onResumed());
            }
            return suspended;
        }

        // true - если удалось войти в критическую секцию non-cancellable
        bool enterNonCancellableSection() noexcept;

        // true, если корутина отменилась
        bool leaveNonCancellableSection() noexcept;

        // Defers an already-requested cancellation while cleanup is running.
        bool enterCleanupSection() noexcept;
        bool leaveCleanupSection() noexcept;

    private:
        enum class SuspendPreparation {
            ReadyToSuspend,
            Preempted,
            Cancelled
        };

        template<typename TRY_ACQUIRE_FUNC, typename RELEASE_RESULT_FUNC, typename ADD_TO_WAITER_FUNC>
        bool tryRegisterWaiter(
            TRY_ACQUIRE_FUNC& tryAcquireFunc,
            RELEASE_RESULT_FUNC& releaseResultFunc,
            ADD_TO_WAITER_FUNC& addToWaiterFunc) {
            StateWord current{m_node->m_state.load(std::memory_order_acquire)};
            while (true) {
                const auto executionState = current.executionState();
                assert(executionState == ExecutionState::Running &&
                    "trySuspend can only be called while the coroutine is running");
                if (executionState != ExecutionState::Running) return false;

                if (current.cancellationState() == CancellationState::Cancelled) {
                    StateWord desired = current.with()
                        .incrementEpoch()
                        .setExecutionState(ExecutionState::Ready);
                    if (m_node->m_state.compare_exchange_strong(
                        current, desired,
                        std::memory_order_seq_cst, std::memory_order_relaxed)) {
                        return false;
                    }
                    continue;
                }

                if (tryAcquireFunc()) {
                    StateWord desired = current.with()
                        .incrementEpoch()
                        .setExecutionState(ExecutionState::Ready);
                    if (m_node->m_state.compare_exchange_strong(
                        current, desired,
                        std::memory_order_seq_cst, std::memory_order_relaxed)) {
                        return false;
                    }
                    releaseResultFunc();
                    continue;
                }

                StateWord desired = current.with()
                    .incrementEpoch()
                    .setExecutionState(ExecutionState::Pending);
                const bool acquiredReference = m_node->tryAcquireReference();
                assert(acquiredReference && "Waiter node must hold a frame reference");
                if (!acquiredReference) return false;
                if (m_node->m_state.compare_exchange_strong(
                    current, desired,
                    std::memory_order_seq_cst, std::memory_order_relaxed)) {
                    addToWaiterFunc(m_node);
                    return true;
                }
                m_node->releaseReference();
            }
        }

        SuspendPreparation trySuspendExecution() noexcept;

        template<typename TRY_ACQUIRE_FUNC, typename RELEASE_RESULT_FUNC>
        bool tryCompleteSuspend(
            TRY_ACQUIRE_FUNC& tryAcquireFunc,
            RELEASE_RESULT_FUNC&& releaseResultFunc,
            SuspendPreparation preparation) {
            StateWord current{m_node->m_state.load(std::memory_order_acquire)};
            while (true) {
                const auto executionState = current.executionState();
                assert(executionState != ExecutionState::Preempted &&
                    "A preempted node must be resolved by trySuspendExecution");

                if (executionState != ExecutionState::Suspend) {
                    if (preparation == SuspendPreparation::Preempted &&
                        executionState == ExecutionState::Ready &&
                        current.cancellationState() != CancellationState::Cancelled) {
                        static_cast<void>(tryAcquireFunc());
                    }
                    return preparation == SuspendPreparation::ReadyToSuspend &&
                        (executionState == ExecutionState::Ready ||
                         executionState == ExecutionState::Running ||
                         executionState == ExecutionState::Completed);
                }
                if (current.cancellationState() == CancellationState::Cancelled) {
                    return preparation == SuspendPreparation::ReadyToSuspend;
                }
                if (!tryAcquireFunc()) {
                    return preparation == SuspendPreparation::ReadyToSuspend;
                }

                StateWord desired = current.with()
                    .incrementEpoch()
                    .setExecutionState(ExecutionState::Ready);
                if (m_node->m_state.compare_exchange_strong(
                    current, desired,
                    std::memory_order_seq_cst, std::memory_order_relaxed)) {
                    return false;
                }
                releaseResultFunc();
                if (current.executionState() == ExecutionState::Ready) {
                    return preparation == SuspendPreparation::ReadyToSuspend;
                }
            }
        }

        static constexpr uint64_t CANCEL_INITIATED_MASK = 0x1ULL;
        static constexpr uint64_t TERMINATED_MASK = 0x2ULL;
        static constexpr uint64_t CREATED_MASK = 0x4ULL;
        static constexpr uint64_t REF_COUNT_INCREMENT = 0x8ULL;
        static constexpr uint64_t REF_COUNT_MASK = ~0x7ULL;

        bool enterCancellationDeferredSection(bool allowCancelled) noexcept;
        void releaseTaskImpl(bool cancelIfLast) noexcept;
        void destroyCoroutine() noexcept;
    protected:
        std::atomic_uint64_t m_taskRefCounter{CREATED_MASK};
        std::atomic_uint64_t m_refCounter{1};

        IAsyncRuntime* m_asyncRuntimePtr{};
        detail::CoroutineNode* m_node{};
        TaskControlBlockBase* m_parentCoroutine{};
        std::atomic<TaskControlBlockBase*> m_activeSymmetricChild{};
        std::coroutine_handle<> m_coroutineHandle{};
    };

}

#endif // SHUTTLE_ASYNC_TASK_CONTROL_BLOCK_BASE_HPP
