//
// Created by Shagu on 21.11.2026.
//

#include "async/coroutine_scope.hpp"

namespace shuttle::async {
    void CoroutineScope::createChild(std::optional<CoroutineScope> &childScopeOpt, IAsyncRuntime* asyncRuntimePtr) noexcept {
        attachChild();
        childScopeOpt.emplace(PrivateCtorTag{}, this, asyncRuntimePtr ? asyncRuntimePtr : this->m_runtime);
    }

    CoroutineScope::CoroutineScope(PrivateCtorTag, CoroutineScope *parentScope, IAsyncRuntime *runtime) noexcept: m_parentScope{parentScope},
                                                                                                                  m_runtime{runtime} {}

    CoroutineScope::~CoroutineScope() noexcept {
        assert((m_childCount.load(std::memory_order_acquire) & CHILD_COUNT_MASK) == 0 &&
            "CoroutineScope destroyed while child tasks are still active!");
        if (m_parentScope != nullptr) {
            m_parentScope->detachChild();
        }
    }

    void CoroutineScope::attachChild() noexcept {
        [[maybe_unused]] const uint64_t prev =
                m_childCount.fetch_add(1, std::memory_order_acq_rel);
        assert((prev & DEATH_SIGNAL_MASK) == 0 &&
            "Cannot attach child task to a closing or closed CoroutineScope");
    }

    void CoroutineScope::detachChild() noexcept {
        const uint64_t prev = m_childCount.fetch_sub(1, std::memory_order_acq_rel);
        assert((prev & CHILD_COUNT_MASK) > 0 &&
            "detachChild() called when active child count is already 0");

        if (prev == (DEATH_SIGNAL_MASK | 1ULL)) {
            assert(m_joinToken && "DEATH_SIGNAL set without valid ScopedJoinToken");
            m_joinToken->wake();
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

    JoinableCoroutineScope::JoinableCoroutineScope(CoroutineScope *parentScope, IAsyncRuntime* asyncRuntimePtr = nullptr) noexcept {
        if (parentScope) {
            parentScope->createChild(m_scopeOpt, asyncRuntimePtr);
        }
        else {
            m_scopeOpt.emplace(CoroutineScope::PrivateCtorTag{}, nullptr, asyncRuntimePtr);
        }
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
