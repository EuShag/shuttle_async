#include "async/task_control_block_base.hpp"

#include <exception>

namespace shuttle::async {

    void detail::resumeCoroutine(detail::CoroutineWorkItem item) noexcept {
        if (!item.coroutine || item.coroutine == std::noop_coroutine()) return;

        if (auto* const node = detail::CoroutineNode::nodeForFrame(
                item.coroutine.address())) {
            StateWord const state{node->m_state.load(std::memory_order_acquire)};
            if (state.executionState() == ExecutionState::Ready) {
                if (auto* const owner = node->m_pOwner.load(std::memory_order_acquire)) {
                    if (!owner->onResumed()) return;
                }
            }
        }

        item.coroutine.resume();
    }

    void detail::CoroutineNode::notifyCompletion() noexcept {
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
        callback(context, owner);
        if (retainedOwner) owner->releaseReference();
    }

    void TaskControlBlockBase::bindCoroutineNode(
        detail::CoroutineNode* node,
        std::coroutine_handle<> coroutine) noexcept {
        assert(node != nullptr);
        m_node = node;
        m_coroutineHandle = coroutine;
        m_node->m_pOwner.store(this, std::memory_order_release);
        m_node->setActiveCoroutine(coroutine);
    }

    void TaskControlBlockBase::activateSymmetricChild(
        TaskControlBlockBase& child,
        std::coroutine_handle<> childCoroutine) noexcept {
        child.m_parentCoroutine = this;
        m_activeSymmetricChild.store(&child, std::memory_order_release);
        child.m_node->m_pExecutor = m_node->m_pExecutor;
        child.m_node->setActiveCoroutine(childCoroutine);
        if (isCancelled()) {
            static_cast<void>(child.tryCancel());
        }
    }

    void TaskControlBlockBase::restoreSymmetricParent() noexcept {
        assert(m_parentCoroutine != nullptr);
        if (!m_parentCoroutine) return;
        TaskControlBlockBase* expected = this;
        static_cast<void>(m_parentCoroutine->m_activeSymmetricChild.compare_exchange_strong(
            expected, nullptr, std::memory_order_acq_rel, std::memory_order_relaxed));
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

    bool detail::CoroutineNode::tryAcquireReference() noexcept {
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

    void detail::CoroutineNode::releaseReference() noexcept {
        if (TaskControlBlockBase* const owner = m_waitOwner.exchange(
            nullptr, std::memory_order_acq_rel)) {
            owner->releaseReference();
        }
    }

    void detail::CoroutineNode::resumeAndReleaseReference() noexcept {
        if (TaskControlBlockBase* const owner = m_waitOwner.exchange(
            nullptr, std::memory_order_acq_rel)) {
            owner->tryResume();
            owner->releaseReference();
        }
    }

    bool TaskControlBlockBase::tryCancel() noexcept {
        StateWord current{m_node->m_state.load(std::memory_order_acquire)};

        while (true) {
            const auto executionState = current.executionState();
            const auto cancellationState = current.cancellationState();

            // 1. Задача ещё не запущена (lazy-состояние до первого resume)
            if ((m_taskRefCounter.load(std::memory_order_acquire) & CREATED_MASK) != 0) {
                if (cancellationState == CancellationState::Cancelled ||
                    cancellationState == CancellationState::CancelPending) {
                    return false;
                }
                if (m_parentCoroutine == nullptr) {
                    terminateTask();
                    return false;
                }
                StateWord desired = current.with()
                    .incrementEpoch()
                    .setCancellationState(CancellationState::Cancelled);

                if (m_node->m_state.compare_exchange_weak(
                        current, desired,
                        std::memory_order_acq_rel,
                        std::memory_order_acquire)) {
                    return true;
                }
                continue;
            }

            // 2. Отмена уже запрошена или выполнена
            if (cancellationState == CancellationState::Cancelled ||
                cancellationState == CancellationState::CancelPending) {
                return false;
            }

            // 3. Корутина внутри NonCancellable-секции — откладываем отмену
            if (cancellationState == CancellationState::NonCancellable &&
                current.cancellationDepth() != 0) {
                StateWord desired = current.with()
                    .setCancellationState(CancellationState::CancelPending)
                    .incrementEpoch();

                if (m_node->m_state.compare_exchange_weak(
                        current, desired,
                        std::memory_order_acq_rel,
                        std::memory_order_acquire)) {
                    return false; // Вернёт false, так как отмена отложена до выхода из секции
                }
                continue;
            }

            // 4. Штатная отмена: ставим Cancelled и увеличиваем эпоху
            StateWord desired = current.with()
                .incrementEpoch()
                .setCancellationState(CancellationState::Cancelled);

            // Будить корутину нужно ТОЛЬКО если она гарантированно спит в Suspend!
            // - Если Ready: она уже выполняется или стоит в очереди экзекутора.
            // - Если Pending: она ещё не заснула и сама увидит Cancelled во 2-м цикле.
            // - Если Preempted: продюсер уже перехватил её, она сама выйдет во 2-м цикле.
            const bool shouldWakeUp = (executionState == ExecutionState::Suspend);
            if (shouldWakeUp) {
                desired = desired.with().setExecutionState(ExecutionState::Ready);
            }

            if (!m_node->m_state.compare_exchange_weak(
                    current, desired,
                    std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                continue;
            }

            // 5. Сначала каскадно отменяем дочернюю задачу (пока `this` гарантированно жив!)
            if (auto* const child =
                    m_activeSymmetricChild.load(std::memory_order_acquire)) {
                static_cast<void>(child->tryCancel());
            }

            // 6. И только в самом конце — пробуждаем корутину, если мы перевели её Suspend -> Ready
            if (shouldWakeUp) {
                auto result = m_node->m_pExecutor
                    ? m_node->m_pExecutor->execute(m_coroutineHandle)
                    : Status{std::unexpected{Error::executor_unavailable}};
                if (!result.has_value()) {
                    detail::resumeCoroutine({m_coroutineHandle});
                }
            }

            return true;
        }
    }


    bool TaskControlBlockBase::tryResume() noexcept {
        StateWord current{m_node->m_state.load(std::memory_order_acquire)};
        while (true) {
            const auto executionState = current.executionState();
            if (executionState == ExecutionState::Ready ||
                executionState == ExecutionState::Preempted) {
                return false;
            }
            if (executionState == ExecutionState::Pending) {
                const StateWord desiredState = current.with()
                    .incrementEpoch()
                    .setExecutionState(ExecutionState::Preempted);
                if (m_node->m_state.compare_exchange_strong(current, desiredState)) {
                    return false;
                }
                continue;
            }
            if (executionState == ExecutionState::Suspend) {
                const StateWord desiredState = current.with()
                    .incrementEpoch()
                    .setExecutionState(ExecutionState::Ready);
                if (m_node->m_state.compare_exchange_strong(current, desiredState)) {
                    if (m_node->m_pExecutor) {
                        auto result = m_node->m_pExecutor->execute(
                            m_coroutineHandle);
                        if (result.has_value()) return true;
                    }
                    detail::resumeCoroutine({m_coroutineHandle});
                    return false;
                }
            }
        }
    }

    bool TaskControlBlockBase::onStarted() noexcept {
        uint64_t current = m_taskRefCounter.load(std::memory_order_acquire);
        while (true) {
            if ((current & CREATED_MASK) == 0) return false;
            const uint64_t desired = current & ~CREATED_MASK;
            if (m_taskRefCounter.compare_exchange_strong(
                current, desired,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    bool TaskControlBlockBase::onResumed() noexcept {
        StateWord current{m_node->m_state.load(std::memory_order_acquire)};
        while (true) {
            m_node->waitForResultRelease();
            assert(current.executionState() == ExecutionState::Ready &&
                "A resumed coroutine must be in Ready state");
            if (current.executionState() != ExecutionState::Ready) return false;

            const StateWord desired = current.with()
                .incrementEpoch()
                .setExecutionState(ExecutionState::Running);
            if (m_node->m_state.compare_exchange_strong(
                current, desired,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
                m_node->waitForResultRelease();
                m_node->clearResultReleaseCallback();
                return true;
            }
        }
    }

    bool TaskControlBlockBase::onCompleted() noexcept {
        StateWord current{m_node->m_state.load(std::memory_order_acquire)};
        while (true) {
            assert(current.executionState() == ExecutionState::Running &&
                "Only a running coroutine can complete");
            if (current.executionState() != ExecutionState::Running) return false;

            const StateWord desired = current.with()
                .incrementEpoch()
                .setExecutionState(ExecutionState::Completed);
            if (m_node->m_state.compare_exchange_strong(
                current, desired,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    TaskControlBlockBase::SuspendPreparation TaskControlBlockBase::trySuspendExecution() noexcept {
        StateWord current{m_node->m_state.load(std::memory_order_acquire)};
        while (true) {
            const auto executionState = current.executionState();
            assert(executionState == ExecutionState::Pending ||
                executionState == ExecutionState::Preempted ||
                executionState == ExecutionState::Ready);

            if (executionState == ExecutionState::Preempted) {
                const StateWord desired = current.with()
                    .incrementEpoch()
                    .setExecutionState(ExecutionState::Ready);
                if (m_node->m_state.compare_exchange_strong(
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
                if (m_node->m_state.compare_exchange_strong(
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
                if (m_node->m_state.compare_exchange_strong(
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
        StateWord current{m_node->m_state.load(std::memory_order_acquire)};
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
            if (m_node->m_state.compare_exchange_strong(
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
        StateWord current{m_node->m_state.load(std::memory_order_acquire)};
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
                    m_node->beginResultRelease();
                }
                if (m_node->m_state.compare_exchange_strong(
                    current, desired,
                    std::memory_order_seq_cst, std::memory_order_relaxed)) {
                    if (releasingResult) {
                        m_node->releaseAcquiredResult();
                        m_node->endResultRelease();
                    }
                    else if (executionState == ExecutionState::Suspend) {
                        auto result = m_node->m_pExecutor
                            ? m_node->m_pExecutor->execute(
                                m_coroutineHandle)
                            : Status{std::unexpected{Error::executor_unavailable}};
                        if (!result.has_value()) {
                            detail::resumeCoroutine({m_coroutineHandle});
                        }
                    }
                    return true;
                }
                if (releasingResult) {
                    m_node->endResultRelease();
                }
            }
            else {
                if (m_node->m_state.compare_exchange_strong(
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
