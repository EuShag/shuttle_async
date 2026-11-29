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
#include <async/detail/coroutine_frame_stack.hpp>
#include "async_result.hpp"

namespace shuttle::async {

    class IExecutor;
    class IThreadPinnedExecutor;

    // =========================================================================
    // ИНТЕРФЕЙС ТОКЕНА КООПЕРАТИВНОГО ОЖИДАНИЯ И СТЕКОВОЕ ХРАНИЛИЩЕ (IJoinToken)
    // =========================================================================

    inline constexpr std::size_t kMaxJoinTokenSize  = 32;
    inline constexpr std::size_t kMaxJoinTokenAlign = alignof(std::max_align_t);

    struct alignas(kMaxJoinTokenAlign) JoinTokenStorage {
        std::byte buffer[kMaxJoinTokenSize];
    };

    class IJoinToken {
    public:
        virtual ~IJoinToken() = default;

        // Крутит кооперативный цикл экзекьютора на текущем потоке
        // (или паркует поток в BlockingScope), пока не будет вызван wake().
        virtual void wait() noexcept = 0;

        // Снимает заморозку с токена и будит экзекьютор-владелец, если тот спал.
        // Вызывается строго один раз на основании атомарного перехода в CoroScope.
        virtual void wake() noexcept = 0;
    };

    // RAII-владелец стекового IJoinToken: гарантирует вызов ~IJoinToken() при выходе из области видимости
    class [[nodiscard]] ScopedJoinToken {
    public:
        ScopedJoinToken() noexcept = default;

        ~ScopedJoinToken() noexcept {
            reset();
        }

        ScopedJoinToken(const ScopedJoinToken&) = delete;
        ScopedJoinToken& operator=(const ScopedJoinToken&) = delete;
        ScopedJoinToken(ScopedJoinToken&&) = delete;
        ScopedJoinToken& operator=(ScopedJoinToken&&) = delete;

        // Конструирует конкретный наследник IJoinToken прямо во внутреннем SBO-буфере
        template <typename TokenT, typename... Args>
        TokenT* emplace(Args&&... args) noexcept {
            static_assert(std::is_base_of_v<IJoinToken, TokenT>, "TokenT must derive from IJoinToken");
            static_assert(sizeof(TokenT) <= kMaxJoinTokenSize, "TokenT exceeds kMaxJoinTokenSize");
            static_assert(alignof(TokenT) <= kMaxJoinTokenAlign, "TokenT exceeds kMaxJoinTokenAlign");

            reset();
            auto* ptr = ::new (static_cast<void*>(m_buffer)) TokenT(std::forward<Args>(args)...);
            m_token = ptr;
            return ptr;
        }

        void reset() noexcept {
            if (m_token != nullptr) {
                std::destroy_at(m_token);
                m_token = nullptr;
            }
        }

        [[nodiscard]] bool hasValue() const noexcept { return m_token != nullptr; }
        [[nodiscard]] IJoinToken* get() const noexcept { return m_token; }
        [[nodiscard]] IJoinToken* operator->() const noexcept {
            assert(m_token != nullptr && "Dereferencing empty ScopedJoinToken");
            return m_token;
        }
        [[nodiscard]] explicit operator bool() const noexcept { return m_token != nullptr; }

    private:
        alignas(kMaxJoinTokenAlign) std::byte m_buffer[kMaxJoinTokenSize]{};
        IJoinToken* m_token{nullptr};
    };

    // =========================================================================
    // БАЗОВЫЙ ИНТЕРФЕЙС ПЛАНИРОВЩИКА (IExecutor)
    // =========================================================================

    class IExecutor {
    public:
        virtual ~IExecutor() = default;

        [[nodiscard]] virtual Status execute(
            std::coroutine_handle<> coro) noexcept = 0;

        [[nodiscard]] static IThreadPinnedExecutor* getThreadPinnedExecutor() noexcept {
            return currentThreadPinnedExecutor;
        }

    protected:
        class [[nodiscard]] ThreadPinnedExecutorGuard {
        public:
            explicit ThreadPinnedExecutorGuard(IThreadPinnedExecutor* threadPinnedExecutor) noexcept
                : m_previousThreadPinnedExecutor{currentThreadPinnedExecutor} {
                currentThreadPinnedExecutor = threadPinnedExecutor;
            }

            ~ThreadPinnedExecutorGuard() noexcept {
                currentThreadPinnedExecutor = m_previousThreadPinnedExecutor;
            }

            ThreadPinnedExecutorGuard(const ThreadPinnedExecutorGuard&) = delete;
            ThreadPinnedExecutorGuard& operator=(const ThreadPinnedExecutorGuard&) = delete;

        private:
            IThreadPinnedExecutor* m_previousThreadPinnedExecutor;
        };

    private:
        inline static thread_local IThreadPinnedExecutor* currentThreadPinnedExecutor{nullptr};
    };

    // =========================================================================
    // ИНТЕРФЕЙС ЭКЗЕКЬЮТОРА, ПРИВЯЗАННОГО К ПОТОКУ ОС (IThreadPinnedExecutor)
    // =========================================================================

    class IThreadPinnedExecutor : public IExecutor {
    public:
        ~IThreadPinnedExecutor() override = default;

        // Конструирует конкретный наследник IJoinToken прямо в стековом буфере storage (placement new).
        [[nodiscard]] virtual bool createJoinToken(ScopedJoinToken& storage) noexcept = 0;

    protected:
        // Вспомогательный шаблон для наследников: проверяет размер/выравнивание на этапе компиляции
        template <typename TokenT, typename... Args>
        [[nodiscard]] static TokenT* emplaceToken(JoinTokenStorage& storage, Args&&... args) noexcept {
            static_assert(std::is_base_of_v<IJoinToken, TokenT>, "TokenT must derive from IJoinToken");
            static_assert(sizeof(TokenT) <= kMaxJoinTokenSize, "TokenT exceeds kMaxJoinTokenSize");
            static_assert(alignof(TokenT) <= kMaxJoinTokenAlign, "TokenT exceeds kMaxJoinTokenAlign");
            return ::new (static_cast<void*>(storage.buffer)) TokenT(std::forward<Args>(args)...);
        }
    };

} // namespace shuttle::async

#endif // SHUTTLEENGINE_IEXECUTOR_HPP
