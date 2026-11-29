//
// Created by Shagu on 21.11.2026.
//

#ifndef SHUTTLE_ASYNC_COROUTINE_SCOPE_HPP
#define SHUTTLE_ASYNC_COROUTINE_SCOPE_HPP

#include <atomic>
#include <cstdint>
#include <optional>

#include "i_executor.hpp"

namespace shuttle::async {

    class IAsyncRuntime;
    class TaskControlBlockBase;

    class CoroutineScope {
    protected:
        struct PrivateCtorTag {
            explicit PrivateCtorTag() noexcept = default;
        };
    public:
        void createChild(std::optional<CoroutineScope>& childScopeOpt, IAsyncRuntime* asyncRuntimePtr = nullptr) noexcept;

        // =====================================================================
        // КОНСТРУКТОР, ДЕСТРУКТОР И УПРАВЛЕНИЕ СЧЁТЧИКОМ ДЕТЕЙ
        // =====================================================================

        // Публичный только с закрытым тегом — создать CoroutineScope извне невозможно
        explicit CoroutineScope(
            PrivateCtorTag,
            CoroutineScope* parentScope = nullptr,
            IAsyncRuntime* runtime = nullptr) noexcept;

        ~CoroutineScope() noexcept;

        CoroutineScope(const CoroutineScope&) = delete;
        CoroutineScope& operator=(const CoroutineScope&) = delete;
        CoroutineScope(CoroutineScope&&) = delete;
        CoroutineScope& operator=(CoroutineScope&&) = delete;

        void attachChild() noexcept;
        void detachChild() noexcept;

        [[nodiscard]] uint64_t activeChildren() const noexcept;
        [[nodiscard]] bool isClosed() const noexcept;
        [[nodiscard]] IAsyncRuntime* runtime() const noexcept;

        // Кооперативное ожидание завершения всех дочерних задач на текущем потоке
        void joinChildren() noexcept;

    private:
        friend class JoinableCoroutineScope;

        static constexpr uint64_t DEATH_SIGNAL_MASK = 1ULL << 63;
        static constexpr uint64_t CHILD_COUNT_MASK  = ~DEATH_SIGNAL_MASK;

        alignas(64) std::atomic_uint64_t m_childCount{0};
        CoroutineScope* m_parentScope{nullptr};
        IAsyncRuntime* m_runtime{nullptr};
        ScopedJoinToken m_joinToken{};
    };

    class JoinableCoroutineScope {
    public:
        ~JoinableCoroutineScope() noexcept;

        JoinableCoroutineScope(const JoinableCoroutineScope&) = delete;
        JoinableCoroutineScope& operator=(const JoinableCoroutineScope&) = delete;
        JoinableCoroutineScope(JoinableCoroutineScope&&) = delete;
        JoinableCoroutineScope& operator=(JoinableCoroutineScope&&) = delete;

        explicit JoinableCoroutineScope(CoroutineScope* parentScope, IAsyncRuntime* asyncRuntimePtr) noexcept;

        CoroutineScope& operator*() noexcept;
        CoroutineScope* operator->() noexcept;
        CoroutineScope* get() noexcept;

    private:
        std::optional<CoroutineScope> m_scopeOpt;
    };
} // namespace shuttle::async

#endif // SHUTTLE_ASYNC_COROUTINE_SCOPE_HPP
