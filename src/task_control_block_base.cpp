#include "async/task_control_block_base.hpp"

#include <exception>

namespace shuttle::async {

    TaskControlBlockBase::TaskControlBlockBase() = default;

    void detail::CoroutineFrameStack::notifyCompletion() noexcept {
        if (StateWord{m_state.load(std::memory_order_acquire)}
                .executionState() != ExecutionState::Completed) {
            return;
        }

        const auto callback =
            m_completionCallback.exchange(nullptr, std::memory_order_acq_rel);
        if (!callback) return;

        void* const context =
            m_completionContext.exchange(nullptr, std::memory_order_relaxed);
        TaskControlBlockBase* const owner = m_pOwner.load(std::memory_order_acquire);
        const bool retainedOwner = owner && owner->tryAcquireReference();
        callback(context);
        if (retainedOwner) owner->releaseReference();
    }

    void TaskControlBlockBase::bindCoroutineFrame(
        detail::CoroutineFrameStack* frameStack,
        std::coroutine_handle<> coroutine) noexcept {
        assert(frameStack != nullptr);
        m_frameStack = frameStack;
        m_coroutineHandle = coroutine;
        if (!m_frameStack->activeCoroutine()) {
            m_frameStack->m_pOwner.store(this, std::memory_order_release);
            m_frameStack->setActiveCoroutine(coroutine);
        }
    }

    void TaskControlBlockBase::activateSymmetricChild(
        TaskControlBlockBase& child,
        std::coroutine_handle<> childCoroutine) noexcept {
        if (m_frameStack != child.m_frameStack) {
            std::terminate();
        }
        child.m_parentCoroutine = this;
        m_frameStack->m_pOwner.store(&child, std::memory_order_release);
        m_frameStack->setActiveCoroutine(childCoroutine);
    }

    void TaskControlBlockBase::restoreSymmetricParent() noexcept {
        assert(m_parentCoroutine != nullptr);
        if (!m_parentCoroutine) return;
        m_frameStack->m_pOwner.store(m_parentCoroutine, std::memory_order_release);
        m_frameStack->setActiveCoroutine(m_parentCoroutine->m_coroutineHandle);
    }

    void TaskControlBlockBase::initCoroutineScope(
        CoroutineScope& parentScope,
        IAsyncRuntime* asyncRuntime) noexcept {
        if (!m_scopeOpt) {
            m_asyncRuntimePtr =
                asyncRuntime != nullptr ? asyncRuntime : parentScope.runtime();
            parentScope.createChild(m_scopeOpt, asyncRuntime);
        }
    }

    bool TaskControlBlockBase::tryAcquireReference() noexcept {
        uint64_t current = m_refCounter.load(std::memory_order_acquire);
        while (true) {
            if (current == 0 || current == UINT64_MAX) {
                return false;
            }
            if (m_refCounter.compare_exchange_weak(
                current, current + 1,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    void TaskControlBlockBase::releaseReference() noexcept {
        const uint64_t previous = m_refCounter.fetch_sub(
            1, std::memory_order_acq_rel);
        assert(previous > 0 &&
            "releaseReference called without a matching acquire");
        if (previous == 1) {
            assert((m_taskRefCounter.load(std::memory_order_acquire) & TERMINATED_MASK) != 0 &&
                "The coroutine frame reference ended before termination");
            destroyCoroutine();
        }
    }

    bool TaskControlBlockBase::tryAcquireTask() noexcept {
        if (!tryAcquireReference()) return false;

        uint64_t current = m_taskRefCounter.load(std::memory_order_acquire);
        while (true) {
            if ((current & CANCEL_INITIATED_MASK) != 0 ||
                (current & REF_COUNT_MASK) == REF_COUNT_MASK) {
                releaseReference();
                return false;
            }

            if (m_taskRefCounter.compare_exchange_weak(
                current, current + REF_COUNT_INCREMENT,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    void TaskControlBlockBase::releaseTask() noexcept {
        releaseTaskImpl(true);
    }

    void TaskControlBlockBase::releaseTaskWithoutCancellation() noexcept {
        releaseTaskImpl(false);
    }

    void TaskControlBlockBase::releaseTaskImpl(bool cancelIfLast) noexcept {
        uint64_t current = m_taskRefCounter.load(std::memory_order_acquire);
        bool initiateCancellation = false;
        while (true) {
            assert((current & REF_COUNT_MASK) >= REF_COUNT_INCREMENT &&
                "releaseTask called without a matching acquire");
            if ((current & REF_COUNT_MASK) < REF_COUNT_INCREMENT) return;

            const bool lastTask = cancelIfLast &&
                (current & REF_COUNT_MASK) == REF_COUNT_INCREMENT;
            initiateCancellation = lastTask &&
                (current & (CANCEL_INITIATED_MASK | TERMINATED_MASK)) == 0;
            uint64_t desired = current - REF_COUNT_INCREMENT;
            if (initiateCancellation) desired |= CANCEL_INITIATED_MASK;

            if (m_taskRefCounter.compare_exchange_weak(
                current, desired,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
                break;
            }
        }

        if (initiateCancellation) {
            tryCancel();
        }
        releaseReference();
    }

    void TaskControlBlockBase::terminateTask() noexcept {
        const uint64_t previous = m_taskRefCounter.fetch_or(
            TERMINATED_MASK, std::memory_order_acq_rel);
        if ((previous & TERMINATED_MASK) == 0) {
            releaseReference();
        }
    }

    bool detail::CoroutineFrameStack::tryAcquireReference() noexcept {
        TaskControlBlockBase* const owner = m_pOwner.load(std::memory_order_acquire);
        if (!owner || !owner->tryAcquireReference()) return false;
        TaskControlBlockBase* expected = nullptr;
        if (m_waitOwner.compare_exchange_strong(
            expected, owner,
            std::memory_order_release, std::memory_order_relaxed)) {
            return true;
        }
        owner->releaseReference();
        return false;
    }

    void detail::CoroutineFrameStack::releaseReference() noexcept {
        if (TaskControlBlockBase* const owner = m_waitOwner.exchange(
            nullptr, std::memory_order_acq_rel)) {
            owner->releaseReference();
        }
    }

    void detail::CoroutineFrameStack::resumeAndReleaseReference() noexcept {
        if (TaskControlBlockBase* const owner = m_waitOwner.exchange(
            nullptr, std::memory_order_acq_rel)) {
            owner->tryResume();
            owner->releaseReference();
        }
    }

    bool TaskControlBlockBase::tryCancel() noexcept {
        StateWord current{m_frameStack->m_state.load(std::memory_order_acquire)};
        while (true) {
            const auto executionState = current.executionState();
            const auto cancellationState = current.cancellationState();
            if (executionState == ExecutionState::Created ||
                executionState == ExecutionState::Completed) {
                terminateTask();
                return false;
            }
            if (
                cancellationState == CancellationState::Cancelled ||
                cancellationState == CancellationState::CancelPending) {
                return false;
            }

            if (cancellationState == CancellationState::NonCancellable &&
                current.cancellationDepth() != 0) {
                StateWord desired = current.with()
                    .setCancellationState(CancellationState::CancelPending)
                    .incrementEpoch();
                if (m_frameStack->m_state.compare_exchange_strong(
                    current, desired,
                    std::memory_order_seq_cst, std::memory_order_relaxed)) {
                    return false;
                }
                continue;
            }

            StateWord desired = current.with()
                .incrementEpoch()
                .setCancellationState(CancellationState::Cancelled);
            if (executionState == ExecutionState::Suspend) {
                desired = desired.with().setExecutionState(ExecutionState::Ready);
            }
            const bool releasingResult = executionState == ExecutionState::Ready;
            if (releasingResult) {
                m_frameStack->beginResultRelease();
            }
            if (!m_frameStack->m_state.compare_exchange_strong(
                current, desired,
                std::memory_order_seq_cst, std::memory_order_relaxed)) {
                if (releasingResult) {
                    m_frameStack->endResultRelease();
                }
                continue;
            }

            if (releasingResult) {
                m_frameStack->releaseAcquiredResult();
                m_frameStack->endResultRelease();
            }
            else if (executionState == ExecutionState::Suspend) {
                auto result = m_frameStack->m_pExecutor
                    ? m_frameStack->m_pExecutor->execute(m_frameStack->activeCoroutine())
                    : Status{std::unexpected{Error::executor_unavailable}};
                if (!result.has_value()) {
                    detail::resumeCoroutine({m_frameStack->activeCoroutine(), m_frameStack});
                }
            }
            return true;
        }
    }

    bool TaskControlBlockBase::tryResume() noexcept {
        StateWord current{m_frameStack->m_state.load(std::memory_order_acquire)};
        while (true) {
            const auto executionState = current.executionState();
            if (executionState == ExecutionState::Ready ||
                executionState == ExecutionState::Running ||
                executionState == ExecutionState::Created ||
                executionState == ExecutionState::Preempted ||
                executionState == ExecutionState::Completed) {
                return false;
            }
            if (executionState == ExecutionState::Pending) {
                const StateWord desiredState = current.with()
                    .incrementEpoch()
                    .setExecutionState(ExecutionState::Preempted);
                if (m_frameStack->m_state.compare_exchange_strong(current, desiredState)) {
                    return false;
                }
                continue;
            }
            if (executionState == ExecutionState::Suspend) {
                const StateWord desiredState = current.with()
                    .incrementEpoch()
                    .setExecutionState(ExecutionState::Ready);
                if (m_frameStack->m_state.compare_exchange_strong(current, desiredState)) {
                    if (m_frameStack->m_pExecutor) {
                        auto result = m_frameStack->m_pExecutor->execute(
                            m_frameStack->activeCoroutine());
                        if (result.has_value()) return true;
                    }
                    detail::resumeCoroutine({m_frameStack->activeCoroutine(), m_frameStack});
                    return false;
                }
            }
        }
    }

    bool TaskControlBlockBase::onStarted() noexcept {
        StateWord current{m_frameStack->m_state.load(std::memory_order_acquire)};
        if (m_parentCoroutine) {
            return current.executionState() == ExecutionState::Running;
        }
        while (true) {
            assert(current.executionState() == ExecutionState::Created &&
                "Initial suspend can only resume a newly created coroutine");
            if (current.executionState() != ExecutionState::Created) return false;

            const StateWord desired = current.with()
                .incrementEpoch()
                .setExecutionState(ExecutionState::Running);
            if (m_frameStack->m_state.compare_exchange_strong(
                current, desired,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    bool TaskControlBlockBase::onResumed() noexcept {
        StateWord current{m_frameStack->m_state.load(std::memory_order_acquire)};
        while (true) {
            m_frameStack->waitForResultRelease();
            assert(current.executionState() == ExecutionState::Ready &&
                "A resumed coroutine must be in Ready state");
            if (current.executionState() != ExecutionState::Ready) return false;

            const StateWord desired = current.with()
                .incrementEpoch()
                .setExecutionState(ExecutionState::Running);
            if (m_frameStack->m_state.compare_exchange_strong(
                current, desired,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
                m_frameStack->waitForResultRelease();
                m_frameStack->clearResultReleaseCallback();
                return true;
            }
        }
    }

    bool TaskControlBlockBase::onCompleted() noexcept {
        if (m_parentCoroutine) {
            return m_frameStack->activeCoroutine() == m_coroutineHandle;
        }
        StateWord current{m_frameStack->m_state.load(std::memory_order_acquire)};
        while (true) {
            assert(current.executionState() == ExecutionState::Running &&
                "Only a running coroutine can complete");
            if (current.executionState() != ExecutionState::Running) return false;

            const StateWord desired = current.with()
                .incrementEpoch()
                .setExecutionState(ExecutionState::Completed);
            if (m_frameStack->m_state.compare_exchange_strong(
                current, desired,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    TaskControlBlockBase::SuspendPreparation TaskControlBlockBase::trySuspendExecution() noexcept {
        StateWord current{m_frameStack->m_state.load(std::memory_order_acquire)};
        while (true) {
            const auto executionState = current.executionState();
            assert(executionState == ExecutionState::Pending ||
                executionState == ExecutionState::Preempted ||
                executionState == ExecutionState::Ready);

            if (executionState == ExecutionState::Preempted) {
                const StateWord desired = current.with()
                    .incrementEpoch()
                    .setExecutionState(ExecutionState::Ready);
                if (m_frameStack->m_state.compare_exchange_strong(
                    current, desired,
                    std::memory_order_seq_cst, std::memory_order_relaxed)) {
                    return SuspendPreparation::Preempted;
                }
                continue;
            }

            if (executionState == ExecutionState::Ready) {
                return SuspendPreparation::Cancelled;
            }

            if (current.cancellationState() == CancellationState::Cancelled) {
                StateWord desired = current.with()
                    .incrementEpoch()
                    .setExecutionState(ExecutionState::Ready);
                if (m_frameStack->m_state.compare_exchange_strong(
                    current, desired,
                    std::memory_order_seq_cst, std::memory_order_relaxed)) {
                    return SuspendPreparation::Cancelled;
                }
                continue;
            }

            if (executionState == ExecutionState::Pending) {
                StateWord desired = current.with()
                    .incrementEpoch()
                    .setExecutionState(ExecutionState::Suspend);
                if (m_frameStack->m_state.compare_exchange_strong(
                    current, desired,
                    std::memory_order_seq_cst, std::memory_order_relaxed)) {
                    return SuspendPreparation::ReadyToSuspend;
                }
                continue;
            }

            return SuspendPreparation::Cancelled;
        }
    }

    bool TaskControlBlockBase::enterNonCancellableSection() noexcept {
        return enterCancellationDeferredSection(false);
    }

    bool TaskControlBlockBase::enterCleanupSection() noexcept {
        return enterCancellationDeferredSection(true);
    }

    bool TaskControlBlockBase::enterCancellationDeferredSection(
        bool allowCancelled) noexcept {
        StateWord current{m_frameStack->m_state.load(std::memory_order_acquire)};
        while (true) {
            const auto cancellationState = current.cancellationState();
            if ((cancellationState == CancellationState::Cancelled && !allowCancelled) ||
                (cancellationState == CancellationState::CancelPending &&
                 current.cancellationDepth() == 0)) {
                return false;
            }

            StateBuilder desired = current.with();
            if (!desired.tryIncrementCancellationDepth()) {
                return false;
            }
            if (cancellationState == CancellationState::Cancelled) {
                desired.setCancellationState(CancellationState::CancelPending);
            }
            else if (cancellationState == CancellationState::Active) {
                desired.setCancellationState(CancellationState::NonCancellable);
            }
            desired.incrementEpoch();
            if (m_frameStack->m_state.compare_exchange_strong(
                current, desired,
                std::memory_order_seq_cst, std::memory_order_relaxed)) {
                return true;
            }
        }
    }

    bool TaskControlBlockBase::leaveCleanupSection() noexcept {
        return leaveNonCancellableSection();
    }

    bool TaskControlBlockBase::leaveNonCancellableSection() noexcept {
        StateWord current{m_frameStack->m_state.load(std::memory_order_acquire)};
        while (true) {
            const auto executionState = current.executionState();
            const auto cancellationState = current.cancellationState();
            const uint64_t cancellationDepth = current.cancellationDepth();
            assert((cancellationState == CancellationState::NonCancellable ||
                cancellationState == CancellationState::CancelPending) &&
                cancellationDepth != 0);
            if ((cancellationState != CancellationState::NonCancellable &&
                 cancellationState != CancellationState::CancelPending) ||
                cancellationDepth == 0) {
                return false;
            }

            StateBuilder desired = current.with();
            if (!desired.tryDecrementCancellationDepth()) {
                return false;
            }
            const uint64_t remainingDepth = cancellationDepth - 1;
            const bool cancellationRequested =
                cancellationState == CancellationState::CancelPending;
            if (remainingDepth == 0) {
                desired.setCancellationState(cancellationRequested
                    ? CancellationState::Cancelled
                    : CancellationState::Active);
            }
            desired.incrementEpoch();
            if (cancellationRequested && remainingDepth == 0) {
                if (executionState == ExecutionState::Suspend) {
                    desired.setExecutionState(ExecutionState::Ready);
                }
                const bool releasingResult = executionState == ExecutionState::Ready;
                if (releasingResult) {
                    m_frameStack->beginResultRelease();
                }
                if (m_frameStack->m_state.compare_exchange_strong(
                    current, desired,
                    std::memory_order_seq_cst, std::memory_order_relaxed)) {
                    if (releasingResult) {
                        m_frameStack->releaseAcquiredResult();
                        m_frameStack->endResultRelease();
                    }
                    else if (executionState == ExecutionState::Suspend) {
                        auto result = m_frameStack->m_pExecutor
                            ? m_frameStack->m_pExecutor->execute(
                                m_frameStack->activeCoroutine())
                            : Status{std::unexpected{Error::executor_unavailable}};
                        if (!result.has_value()) {
                            detail::resumeCoroutine({m_frameStack->activeCoroutine(), m_frameStack});
                        }
                    }
                    return true;
                }
                if (releasingResult) {
                    m_frameStack->endResultRelease();
                }
            }
            else {
                if (m_frameStack->m_state.compare_exchange_strong(
                    current, desired,
                    std::memory_order_seq_cst, std::memory_order_relaxed)) {
                    return cancellationRequested && remainingDepth == 0;
                }
            }
        }
    }

    void TaskControlBlockBase::destroyCoroutine() noexcept {
        const auto handle = m_coroutineHandle;
        if (handle) {
            handle.destroy();
        }
    }

}
