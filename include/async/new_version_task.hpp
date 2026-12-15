#ifndef SHUTTLE_ASYNC_NEW_VERSION_TASK_HPP
#define SHUTTLE_ASYNC_NEW_VERSION_TASK_HPP

#include <atomic>
#include <concepts>
#include <coroutine>
#include <optional>
#include <type_traits>
#include <utility>

#include "concurrentqueue.h"
#include "intrusive_ptr.hpp"
#include "task_state.hpp"
#include "coroutine_scope.hpp"

namespace shuttle::async {

    struct ContinuationContext {
        IExecutor* executor{};
        std::coroutine_handle<> coroutine{};
    };

    template<typename Provider>
    concept TaskResultProvider = requires(
        Provider const& constProvider,
        Provider& provider,
        IntrusivePtr<IWaitNode> waiter,
        ConsumeResultToken&& token) {
        // 1. Лёгкая проверка для 3-го цикла (без захвата и побочных эффектов)
        { constProvider.hasResult() } -> std::convertible_to<bool>;

        // 2. Атомарный захват права на результат (для Push/Shared возвращает валидный фиктивный токен)
        { provider.tryAcquireResult() } -> std::same_as<ConsumeResultToken>;

        // 3. Постановка интрузивной нodы в очередь ожидания продюсера
        { provider.addWaiter(std::move(waiter)) } noexcept;

        // 4. Штатное извлечение результата в await_resume
        provider.takeResult(std::move(token));

        // 5. Уничтожение значения / освобождение слота при отмене или разрушении авайтера
        { provider.releaseResult(std::move(token)) } noexcept;
    };

    template<TaskResultProvider Provider>
    using ProviderResult_t = decltype(std::declval<Provider&>().takeResult(std::declval<ConsumeResultToken&&>()));

    template<TaskResultProvider Provider>
    class AcquiredResult {
    public:
        constexpr AcquiredResult() noexcept = default;

        constexpr AcquiredResult(Provider& provider, ConsumeResultToken&& token) noexcept
            : m_provider{token.valid() ? &provider : nullptr}
        , m_token{std::move(token)} {}

        AcquiredResult(AcquiredResult const&) = delete;
        AcquiredResult& operator=(AcquiredResult const&) = delete;

        constexpr AcquiredResult(AcquiredResult&& other) noexcept
            : m_provider{std::exchange(other.m_provider, nullptr)}
        , m_token{std::move(other.m_token)} {}

        constexpr AcquiredResult& operator=(AcquiredResult&& other) noexcept {
            if (this != &other) {
                reset();
                m_provider = std::exchange(other.m_provider, nullptr);
                m_token = std::move(other.m_token);
            }
            return *this;
        }

        ~AcquiredResult() {
            reset();
        }

        [[nodiscard]] constexpr bool valid() const noexcept {
            return m_provider != nullptr && m_token.valid();
        }

        [[nodiscard]] explicit constexpr operator bool() const noexcept {
            return valid();
        }

        // Штатное извлечение результата в await_resume (отключает вызов releaseResult в деструкторе)
        [[nodiscard]] decltype(auto) take() {
            auto* provider = std::exchange(m_provider, nullptr);
            return provider->takeResult(std::move(m_token));
        }

        // Принудительное освобождение (можно вызвать явно при отмене или сработает в ~AcquiredResult)
        void reset() noexcept {
            if (m_provider && m_token.valid()) {
                auto* provider = std::exchange(m_provider, nullptr);
                provider->releaseResult(std::move(m_token));
            }
        }

    private:
        Provider* m_provider{nullptr};
        ConsumeResultToken m_token{};
    };

    template<typename T>
    class TaskPromise;

    template<typename T>
    class UniqueTaskPromise;

    template<typename T>
    class SharedTaskPromise;

    template<typename T>
    class Task {
    public:
        using promise_type = TaskPromise<T>;
    };

    template<typename T>
    class UniqueTask {
    public:
        using promise_type = UniqueTaskPromise<T>;
    };

    template<typename T>
    class SharedTask {
    public:
        using promise_type = SharedTaskPromise<T>;
    };

    class TaskWaitNodeData {
    protected:
        TaskWaitNodeData(
            std::coroutine_handle<> coroutine,
            IExecutor* executor) noexcept
            : m_coroutine(coroutine),
              m_executor(executor) {}

        std::coroutine_handle<> m_coroutine{};
        IExecutor* m_executor{};
    };

    class TaskWaitNode : public IWaitNode, protected TaskWaitNodeData {
    public:
        using TaskWaitNodeData::TaskWaitNodeData;
    };

    template<typename T>
    class ResultTaskWaitNode : public IResultWaitNode<T>, protected TaskWaitNodeData {
    public:
        using TaskWaitNodeData::TaskWaitNodeData;
    };

    class TaskPromiseBase {
    public:
        [[nodiscard]] std::suspend_always initial_suspend() const noexcept {
            return {};
        }
        bool onResume();
    };

    class ScopedTaskPromise : public TaskPromiseBase {
    public:
        ScopedTaskPromise();
        bool tryCancel();
        bool tryAcquireRef();
        void releaseRef();
        void terminate();
    private:
        std::atomic_uint64_t m_referenceCount{};
        CoroutineScope* m_parentScope{};
        std::atomic_uint64_t m_executionState{};
    };

    template<typename T>
    class TaskPromise : public TaskPromiseBase {
    public:
        TaskPromise() = default;
    private:
        ScopedTaskPromise* m_rootScopedTask{};
        std::coroutine_handle<> m_callerHandle{};
    };


    template<typename T>
    class UniqueTaskPromise : public ScopedTaskPromise {
    public:
        UniqueTaskPromise() = default;
    private:
        IntrusiveStrongRef<IWaitNode> m_waiter;
    };

    template<typename T>
    class SharedTaskPromise : public ScopedTaskPromise {
    public:
        SharedTaskPromise() = default;

        void releaseTaskRef();
        bool tryAcquireTaskRef();
    private:
        std::atomic_uint64_t m_taskRefCount{};
        moodycamel::ConcurrentQueue<IntrusiveStrongRef<IWaitNode>> m_waiters{};
    };

}

#endif // SHUTTLE_ASYNC_NEW_VERSION_TASK_HPP
