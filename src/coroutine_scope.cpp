//
// Created by Shagu on 21.11.2026.
//

#include "async/coroutine_scope.hpp"
#include "async/task_control_block_base.hpp"

#include <exception>
#include <utility>

namespace shuttle::async {
    CoroutineScope::CoroutineScope(
        PrivateCtorTag,
        IAsyncRuntime* runtime) noexcept
        : m_runtime{runtime} {}

    CoroutineScope::~CoroutineScope() noexcept {
        if (activeChildren() != 0) std::terminate();
        TaskControlBlockBase* child = nullptr;
        while (m_children.try_dequeue(child)) {
            child->releaseReference();
        }
    }

    void CoroutineScope::attachChild() noexcept {
        if (!tryAttachChild()) std::terminate();
    }

    bool CoroutineScope::tryAttachChild() noexcept {
        uint64_t current = m_childCount.load(std::memory_order_acquire);
        while (true) {
            if ((current & DEATH_SIGNAL_MASK) != 0) {
                return false;
            }
            if (m_childCount.compare_exchange_weak(
                current, current + 1,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
    }

    void CoroutineScope::detachChild() noexcept {
        const uint64_t prev = m_childCount.fetch_sub(1, std::memory_order_acq_rel);
        assert((prev & CHILD_COUNT_MASK) > 0 &&
            "detachChild() called when active child count is already 0");

        if (prev == (DEATH_SIGNAL_MASK | 1ULL)) {
            if (m_joinToken) m_joinToken->wake();
            if (auto* const waiter = m_joinWaiter.exchange(
                    nullptr, std::memory_order_acq_rel)) {
                waiter->resumeAndReleaseReference();
            }
        }
    }

    uint64_t CoroutineScope::activeChildren() const noexcept {
        return m_childCount.load(std::memory_order_acquire) & CHILD_COUNT_MASK;
    }

    bool CoroutineScope::isClosed() const noexcept {
        return (m_childCount.load(std::memory_order_acquire) & DEATH_SIGNAL_MASK) != 0;
    }

    IAsyncRuntime * CoroutineScope::runtime() const noexcept {
        return m_runtime;
    }

    bool CoroutineScope::closeWhenEmpty() noexcept {
        uint64_t current = m_childCount.load(std::memory_order_acquire);
        while ((current & CHILD_COUNT_MASK) == 0) {
            if ((current & DEATH_SIGNAL_MASK) != 0) return true;
            if (m_childCount.compare_exchange_weak(
                current, current | DEATH_SIGNAL_MASK,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    }

    void CoroutineScope::registerJoinWaiter(
        detail::CoroutineNode* waiter) noexcept {
        detail::CoroutineNode* expected = nullptr;
        if (!m_joinWaiter.compare_exchange_strong(
            expected, waiter,
            std::memory_order_release, std::memory_order_relaxed)) {
            std::terminate();
        }

        const uint64_t previous = m_childCount.fetch_or(
            DEATH_SIGNAL_MASK, std::memory_order_acq_rel);
        if ((previous & CHILD_COUNT_MASK) == 0) {
            if (auto* const registered = m_joinWaiter.exchange(
                    nullptr, std::memory_order_acq_rel)) {
                registered->resumeAndReleaseReference();
            }
        }
    }

    void CoroutineScope::onChildCompleted(TaskControlBlockBase* child) noexcept {
        detachChild();
        child->releaseTaskWithoutCancellation();
    }

    void CoroutineScope::childCompletionCallback(
        void* context,
        TaskControlBlockBase* child) noexcept {
        static_cast<CoroutineScope*>(context)->onChildCompleted(child);
    }

    void CoroutineScope::cancelAll() noexcept {
        const std::size_t childCount = m_children.size_approx();
        for (std::size_t i = 0; i < childCount; ++i) {
            TaskControlBlockBase* child = nullptr;
            if (!m_children.try_dequeue(child)) continue;
            child->tryCancel();
            if (!m_children.enqueue(child)) std::terminate();
        }
    }

    void CoroutineScope::joinChildren() noexcept {
        uint64_t expected = 0;
        if (m_childCount.compare_exchange_strong(
            expected, DEATH_SIGNAL_MASK,
            std::memory_order_acq_rel,
            std::memory_order_acquire)) {
            return;
        }

        IThreadPinnedExecutor* pinnedExec = IExecutor::getThreadPinnedExecutor();
        assert(pinnedExec != nullptr &&
            "CoroutineScope::joinChildren() requires an active IThreadPinnedExecutor on the current thread");

        [[maybe_unused]] const bool created = pinnedExec->createJoinToken(m_joinToken);
        assert(created && m_joinToken && "IThreadPinnedExecutor::createJoinToken() failed to construct token");

        if (const uint64_t prev = m_childCount.fetch_or(DEATH_SIGNAL_MASK, std::memory_order_acq_rel); (prev & CHILD_COUNT_MASK) == 0) {
            m_joinToken->wake();
        }

        m_joinToken->wait();
        m_joinToken.reset();
    }

    JoinableCoroutineScope::~JoinableCoroutineScope() noexcept {
        m_scopeOpt->joinChildren();
    }

    JoinableCoroutineScope::JoinableCoroutineScope(
        IAsyncRuntime* asyncRuntimePtr) noexcept {
        m_scopeOpt.emplace(CoroutineScope::PrivateCtorTag{}, asyncRuntimePtr);
    }

    CoroutineScope& JoinableCoroutineScope::operator*() noexcept {
        return *m_scopeOpt;
    }

    CoroutineScope* JoinableCoroutineScope::operator->() noexcept {
        return &*m_scopeOpt;
    }

    CoroutineScope* JoinableCoroutineScope::get() noexcept {
        return &*m_scopeOpt;
    }
}
