#ifndef SHUTTLE_ASYNC_TASK_CONTROL_BLOCK_BASE_HPP
#define SHUTTLE_ASYNC_TASK_CONTROL_BLOCK_BASE_HPP

#include <atomic>
#include <cassert>
#include <cstdint>
#include <optional>

#include <async/coroutine_scope.hpp>
#include <async/detail/coroutine_frame_stack.hpp>
#include <async/error.hpp>
#include <async/i_executor.hpp>
#include <async/task_state.hpp>

namespace shuttle::async {
    class TaskControlBlockBase {
    public:
        TaskControlBlockBase();

        void initCoroutineScope(CoroutineScope& parentScope, IAsyncRuntime* asyncRuntime = nullptr) noexcept;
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
        void bindCoroutineFrame(
            detail::CoroutineFrameStack* frameStack,
            std::coroutine_handle<> coroutine) noexcept;
        void activateSymmetricChild(
            TaskControlBlockBase& child,
            std::coroutine_handle<> childCoroutine) noexcept;
        void restoreSymmetricParent() noexcept;
        [[nodiscard]] bool isChainRoot() const noexcept {
            return m_parentCoroutine == nullptr;
        }
        [[nodiscard]] bool isCancelled() const noexcept {
            return StateWord{m_frameStack->m_state.load(std::memory_order_acquire)}
                .cancellationState() == CancellationState::Cancelled;
        }
        [[nodiscard]] detail::CoroutineFrameStack* frameStack() const noexcept {
            return m_frameStack;
        }
        void setResultReleaseCallback(
            void* context,
            detail::CoroutineFrameStack::ResultReleaseCallback callback) noexcept {
            m_frameStack->setResultReleaseCallback(context, callback);
        }

        // Для broadcast каналов, где потоки не конкурируют за объект, а просто ждут сигнала
        // (События, таски, broadcast каналы, файловое чтение)
        template<typename IS_READY_FUNC, typename ADD_TO_WAITER_FUNC>
        bool trySuspend(IS_READY_FUNC&& isValueReadyFunc, ADD_TO_WAITER_FUNC&& addToWaiterFunc) {
            auto releaseResult = []() noexcept {};
            if (!tryRegisterWaiter(isValueReadyFunc, releaseResult, addToWaiterFunc)) return false;
            const auto preparation = trySuspendExecution();
            return tryCompleteSuspend(isValueReadyFunc, releaseResult, preparation);
        }

        // Используется для каналов, где значение захватывается из MPMC очереди значений.
        // Если в третьем цикле CAS не удалось перевести в Ready, результат должен быть освобожден через releaseResultFunc().
        // Семафоры, мьютексы, MPMC каналы, очереди значений.
        template<typename TRY_ACQUIRE_RESULT_FUNC, typename RELEASE_RESULT_FUNC, typename ADD_TO_WAITER_FUNC>
        bool trySuspend(
            TRY_ACQUIRE_RESULT_FUNC&& tryAcquireResultFunc,
            RELEASE_RESULT_FUNC&& releaseResultFunc,
            ADD_TO_WAITER_FUNC&& addToWaiterFunc) {
            if (!tryRegisterWaiter(tryAcquireResultFunc, releaseResultFunc, addToWaiterFunc)) return false;
            const auto preparation = trySuspendExecution();
            return tryCompleteSuspend(tryAcquireResultFunc, releaseResultFunc, preparation);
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
            StateWord current{m_frameStack->m_state.load(std::memory_order_acquire)};
            while (true) {
                const auto executionState = current.executionState();
                assert(executionState == ExecutionState::Running &&
                    "trySuspend can only be called while the coroutine is running");
                if (executionState != ExecutionState::Running) return false;

                if (current.cancellationState() == CancellationState::Cancelled) {
                    StateWord desired = current.with()
                        .incrementEpoch()
                        .setExecutionState(ExecutionState::Ready);
                    if (m_frameStack->m_state.compare_exchange_strong(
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
                    if (m_frameStack->m_state.compare_exchange_strong(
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
                const bool acquiredReference = m_frameStack->tryAcquireReference();
                assert(acquiredReference && "Waiter node must hold a frame reference");
                if (!acquiredReference) return false;
                if (m_frameStack->m_state.compare_exchange_strong(
                    current, desired,
                    std::memory_order_seq_cst, std::memory_order_relaxed)) {
                    addToWaiterFunc(m_frameStack);
                    return true;
                }
                m_frameStack->releaseReference();
            }
        }

        SuspendPreparation trySuspendExecution() noexcept;

        template<typename TRY_ACQUIRE_FUNC, typename RELEASE_RESULT_FUNC>
        bool tryCompleteSuspend(
            TRY_ACQUIRE_FUNC& tryAcquireFunc,
            RELEASE_RESULT_FUNC&& releaseResultFunc,
            SuspendPreparation preparation) {
            StateWord current{m_frameStack->m_state.load(std::memory_order_acquire)};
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
                        executionState == ExecutionState::Ready;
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
                if (m_frameStack->m_state.compare_exchange_strong(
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
        static constexpr uint64_t REF_COUNT_INCREMENT = 0x4ULL;
        static constexpr uint64_t REF_COUNT_MASK = ~0x3ULL;

        bool enterCancellationDeferredSection(bool allowCancelled) noexcept;
        void releaseTaskImpl(bool cancelIfLast) noexcept;
        void destroyCoroutine() noexcept;
    protected:
        std::optional<CoroutineScope> m_scopeOpt;
        std::atomic_uint64_t m_taskRefCounter{};
        std::atomic_uint64_t m_refCounter{1};

        IAsyncRuntime* m_asyncRuntimePtr{};
        detail::CoroutineFrameStack* m_frameStack{};
        TaskControlBlockBase* m_parentCoroutine{};
        std::coroutine_handle<> m_coroutineHandle{};
    };

}

#endif // SHUTTLE_ASYNC_TASK_CONTROL_BLOCK_BASE_HPP
