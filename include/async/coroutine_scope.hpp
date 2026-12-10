//
// Created by Shagu on 21.11.2026.
//

#ifndef SHUTTLE_ASYNC_COROUTINE_SCOPE_HPP
#define SHUTTLE_ASYNC_COROUTINE_SCOPE_HPP

#include <atomic>
#include <cstdint>
#include <optional>

#include "concurrentqueue.h"
#include "i_executor.hpp"

namespace shuttle::async {

    namespace detail {
        class CoroutineNode;
    }

    class IAsyncRuntime;
    class TaskControlBlockBase;
    template<typename T>
    class Task;

    class CoroutineScope {
    public:
        class JoinAwaitable;
        struct PrivateCtorTag {
            explicit PrivateCtorTag() noexcept = default;
        };

        explicit CoroutineScope(
            IExecutor& executor,
            IAsyncRuntime* runtime = nullptr) noexcept
            : m_runtime(runtime),
              m_executor(&executor) {}

        template<typename T>
        [[nodiscard]] Status spawn(Task<T>&& task) noexcept;
        [[nodiscard]] JoinAwaitable join() noexcept;

        // =====================================================================
        // КОНСТРУКТОР, ДЕСТРУКТОР И УПРАВЛЕНИЕ СЧЁТЧИКОМ ДЕТЕЙ
        // =====================================================================

        explicit CoroutineScope(
            PrivateCtorTag,
            IAsyncRuntime* runtime = nullptr) noexcept;

        ~CoroutineScope() noexcept;

        CoroutineScope(const CoroutineScope&) = delete;
        CoroutineScope& operator=(const CoroutineScope&) = delete;
        CoroutineScope(CoroutineScope&&) = delete;
        CoroutineScope& operator=(CoroutineScope&&) = delete;

        void attachChild() noexcept;
        [[nodiscard]] bool tryAttachChild() noexcept;
        void detachChild() noexcept;

        [[nodiscard]] uint64_t activeChildren() const noexcept;
        [[nodiscard]] bool isClosed() const noexcept;
        [[nodiscard]] IAsyncRuntime* runtime() const noexcept;

        // Call on the scope's managing thread. Requests cancellation without waiting.
        void cancelAll() noexcept;

        // Кооперативное ожидание завершения всех дочерних задач на текущем потоке
        void joinChildren() noexcept;

    private:
        friend class JoinableCoroutineScope;
        friend class JoinAwaitable;

        void registerJoinWaiter(detail::CoroutineNode* waiter) noexcept;
        [[nodiscard]] bool closeWhenEmpty() noexcept;
        void onChildCompleted(TaskControlBlockBase* child) noexcept;
        static void childCompletionCallback(
            void* context,
            TaskControlBlockBase* child) noexcept;

        static constexpr uint64_t DEATH_SIGNAL_MASK = 1ULL << 63;
        static constexpr uint64_t CHILD_COUNT_MASK  = ~DEATH_SIGNAL_MASK;

        alignas(64) std::atomic_uint64_t m_childCount{0};
        IAsyncRuntime* m_runtime{nullptr};
        IExecutor* m_executor{};
        std::atomic<detail::CoroutineNode*> m_joinWaiter{};
        moodycamel::ConcurrentQueue<TaskControlBlockBase*> m_children;
        ScopedJoinToken m_joinToken{};
    };

    class JoinableCoroutineScope {
    public:
        ~JoinableCoroutineScope() noexcept;

        JoinableCoroutineScope(const JoinableCoroutineScope&) = delete;
        JoinableCoroutineScope& operator=(const JoinableCoroutineScope&) = delete;
        JoinableCoroutineScope(JoinableCoroutineScope&&) = delete;
        JoinableCoroutineScope& operator=(JoinableCoroutineScope&&) = delete;

        explicit JoinableCoroutineScope(IAsyncRuntime* asyncRuntimePtr) noexcept;

        CoroutineScope& operator*() noexcept;
        CoroutineScope* operator->() noexcept;
        CoroutineScope* get() noexcept;

    private:
        std::optional<CoroutineScope> m_scopeOpt;
    };
} // namespace shuttle::async

#endif // SHUTTLE_ASYNC_COROUTINE_SCOPE_HPP
