//
// Created by Shagu on 12.10.2026.
//

#ifndef SHUTTLEENGINE_IEXECUTOR_HPP
#define SHUTTLEENGINE_IEXECUTOR_HPP

#include <cassert>
#include <coroutine>
#include <cstddef>
#include <memory>
#include <new>

#include <async/error.hpp>
#include <async/detail/coroutine_node.hpp>
#include "async_result.hpp"

namespace shuttle::async {

    class IExecutor;

    // =========================================================================
    // БАЗОВЫЙ ИНТЕРФЕЙС ПЛАНИРОВЩИКА (IExecutor)
    // =========================================================================

    class IExecutor {
    public:
        virtual ~IExecutor() = default;

        [[nodiscard]] virtual Status execute(
            std::coroutine_handle<> coro) noexcept = 0;

        [[nodiscard]] static IExecutor* getThreadPinnedExecutor() noexcept {
            return currentThreadPinnedExecutor;
        }

    protected:
        class [[nodiscard]] ThreadPinnedExecutorGuard {
        public:
            explicit ThreadPinnedExecutorGuard(IExecutor* threadPinnedExecutor) noexcept
                : m_previousThreadPinnedExecutor{currentThreadPinnedExecutor} {
                currentThreadPinnedExecutor = threadPinnedExecutor;
            }

            ~ThreadPinnedExecutorGuard() noexcept {
                currentThreadPinnedExecutor = m_previousThreadPinnedExecutor;
            }

            ThreadPinnedExecutorGuard(const ThreadPinnedExecutorGuard&) = delete;
            ThreadPinnedExecutorGuard& operator=(const ThreadPinnedExecutorGuard&) = delete;

        private:
            IExecutor* m_previousThreadPinnedExecutor;
        };

    private:
        inline static thread_local IExecutor* currentThreadPinnedExecutor{nullptr};
    };

} // namespace shuttle::async

#endif // SHUTTLEENGINE_IEXECUTOR_HPP
