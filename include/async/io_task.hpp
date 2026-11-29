#pragma once

#include <coroutine>
#include <expected>
#include <optional>
#include <utility>

#include <async/intrusive_ptr.hpp>
#include <async/runtime_result_code.hpp>

namespace shuttle::async {

    template<typename T>
    class IIoTaskToken : public IntrusiveRefCounted {
    public:
        virtual ~IIoTaskToken() = default;

        [[nodiscard]] virtual bool isReady() const noexcept = 0;

        // Returns false if completion won the race and the caller need not suspend.
        [[nodiscard]] virtual bool awaitSuspend(
            std::coroutine_handle<> continuation) noexcept = 0;

        // Cancellation is reported as operation_cancelled if it wins the completion race.
        [[nodiscard]] virtual std::expected<T, RuntimeResultCode> takeResult() = 0;
        virtual void cancel() noexcept = 0;
    };

    template<typename T>
    class IoTask {
    public:
        using Result = std::expected<T, RuntimeResultCode>;

        IoTask() noexcept = default;
        explicit IoTask(IntrusivePtr<IIoTaskToken<T>>&& token) noexcept
            : m_token{std::move(token)} {}
        explicit IoTask(RuntimeResultCode error) noexcept
            : m_error{error} {}

        IoTask(IoTask const&) = delete;
        IoTask& operator=(IoTask const&) = delete;
        IoTask(IoTask&&) noexcept = default;
        IoTask& operator=(IoTask&&) noexcept = default;

        void cancel() noexcept {
            if (m_token) {
                m_token->cancel();
            }
        }

        class Awaiter {
        public:
            Awaiter(
                std::optional<IntrusiveStrongRef<IIoTaskToken<T>>> token,
                RuntimeResultCode error) noexcept
                : m_token{std::move(token)}, m_error{error} {}

            [[nodiscard]] bool await_ready() const noexcept {
                return !m_token || (*m_token)->isReady();
            }

            [[nodiscard]] bool await_suspend(
                std::coroutine_handle<> continuation) noexcept {
                return (*m_token)->awaitSuspend(continuation);
            }

            [[nodiscard]] Result await_resume() {
                return m_token
                    ? (*m_token)->takeResult()
                    : Result{std::unexpected{m_error}};
            }

            void cancel() noexcept {
                if (m_token) {
                    (*m_token)->cancel();
                }
            }

        private:
            std::optional<IntrusiveStrongRef<IIoTaskToken<T>>> m_token;
            RuntimeResultCode m_error{RuntimeResultCode::invalid_argument};
        };

        [[nodiscard]] Awaiter operator co_await() & noexcept {
            return Awaiter{m_token.tryGetStrongRef(), m_error};
        }

        [[nodiscard]] Awaiter operator co_await() && noexcept {
            auto token = m_token.tryGetStrongRef();
            m_token.reset();
            return Awaiter{std::move(token), m_error};
        }

    private:
        IntrusivePtr<IIoTaskToken<T>> m_token;
        RuntimeResultCode m_error{RuntimeResultCode::invalid_argument};
    };

}
