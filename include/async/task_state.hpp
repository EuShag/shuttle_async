//
// Created by Shagu on 30.10.2026.
//

#ifndef SHUTTLE_ASYNC_TASK_STATE_HPP
#define SHUTTLE_ASYNC_TASK_STATE_HPP
#include <atomic>
#include <coroutine>
#include <variant>

#include <cstdint>

namespace shuttle::async {

    class IExecutor;
    class TaskControlBlockBase;

    template <typename T>
    class ConsumeResultToken;

    class StateBuilder;

    class IWaitNodeBase {
    public:
        virtual void notifyClosed() noexcept = 0;
        virtual ~IWaitNodeBase() = default;
    };

    class IWaitNode : public IWaitNodeBase {
    public:
        virtual bool tryNotify() noexcept = 0;
        ~IWaitNode() override = default;
    };

    template <typename T>
    class IResultWaitNode : public IWaitNodeBase {
    public:
        virtual bool tryNotify(ConsumeResultToken<T>&& token) noexcept = 0;
        ~IResultWaitNode() override = default;
    };

    enum class ExecutionState : uint64_t {
        Created = 0,
        Ready = 1,
        Pending = 2,
        Suspend = 3,
        Preempted = 4,
        Running = 5,
        Completed = 6
    };

    enum class CancellationState : uint64_t {
        Active = 0,
        NonCancellable = 1,
        CancelPending = 2,
        Cancelled = 3
    };

    // =========================================================================
    // БИТОВАЯ КАРТА АВТОМАТА СОСТОЯНИЙ (64 бита)
    // =========================================================================
    //
    // [ Биты 63..16 (48 бит) ] : Эпоха / поколение (защита от ABA)
    // [ Биты 15..5  (11 бит) ] : Глубина NonCancellable
    // [ Биты 4..3   (2 бита) ] : Состояние отмены
    // [ Биты 2..0   (3 бита) ] : Состояние выполнения
    // =========================================================================

    namespace detail {
        inline constexpr uint64_t EXECUTION_MASK        = 0x0007ULL;
        inline constexpr uint64_t CANCELLATION_MASK     = 0x0018ULL;
        inline constexpr uint64_t CANCELLATION_DEPTH_SHIFT = 5ULL;
        inline constexpr uint64_t CANCELLATION_DEPTH_MASK = 0xFFE0ULL;
        inline constexpr uint64_t MAX_CANCELLATION_DEPTH =
            CANCELLATION_DEPTH_MASK >> CANCELLATION_DEPTH_SHIFT;
        inline constexpr uint64_t ALL_FLAGS_MASK        = 0xFFFFULL;

        inline constexpr uint64_t EPOCH_SHIFT           = 16ULL;
        inline constexpr uint64_t EPOCH_INCREMENT       = 0x00010000ULL;
        inline constexpr uint64_t EPOCH_MASK            = 0xFFFFFFFFFFFF0000ULL;
        // =========================================================================
        // State-word bit operations
        // =========================================================================

        [[nodiscard]] constexpr uint64_t getEpoch(uint64_t raw_value) noexcept {
            return raw_value >> EPOCH_SHIFT;
        }

        [[nodiscard]] constexpr uint64_t getExecutionState(uint64_t raw_value) noexcept {
            return raw_value & EXECUTION_MASK;
        }

        [[nodiscard]] constexpr uint64_t getCancellationState(uint64_t raw_value) noexcept {
            return (raw_value & CANCELLATION_MASK) >> 3;
        }

        [[nodiscard]] constexpr uint64_t getCancellationDepth(uint64_t raw_value) noexcept {
            return (raw_value & CANCELLATION_DEPTH_MASK) >> CANCELLATION_DEPTH_SHIFT;
        }

        [[nodiscard]] constexpr uint64_t setExecutionState(uint64_t raw_value, uint64_t new_state) noexcept {
            return (raw_value & ~EXECUTION_MASK) | (new_state & EXECUTION_MASK);
        }

        [[nodiscard]] constexpr uint64_t setCancellationState(
            uint64_t raw_value,
            CancellationState state) noexcept {
            return (raw_value & ~CANCELLATION_MASK) |
                ((static_cast<uint64_t>(state) << 3) & CANCELLATION_MASK);
        }

        [[nodiscard]] constexpr uint64_t setCancellationDepth(
            uint64_t raw_value,
            uint64_t depth) noexcept {
            return (raw_value & ~CANCELLATION_DEPTH_MASK) |
                ((depth << CANCELLATION_DEPTH_SHIFT) & CANCELLATION_DEPTH_MASK);
        }

        [[nodiscard]] constexpr uint64_t incrementEpoch(uint64_t raw_value) noexcept {
            const uint64_t epoch = ((raw_value & EPOCH_MASK) + EPOCH_INCREMENT) & EPOCH_MASK;
            return (raw_value & ALL_FLAGS_MASK) | epoch;
        }
    }

    class StateWord {
    public:
        constexpr StateWord() noexcept = default;
        explicit constexpr StateWord(uint64_t raw) noexcept : m_raw(raw) {}
        explicit constexpr StateWord(ExecutionState state) noexcept
            : m_raw(static_cast<uint64_t>(state) & detail::EXECUTION_MASK) {}

        constexpr operator uint64_t&() noexcept { return m_raw; }
        constexpr operator uint64_t const&() const noexcept { return m_raw; }
        [[nodiscard]] constexpr uint64_t epoch() const noexcept { return detail::getEpoch(m_raw); }
        [[nodiscard]] constexpr ExecutionState executionState() const noexcept {
            return static_cast<ExecutionState>(detail::getExecutionState(m_raw));
        }
        [[nodiscard]] constexpr CancellationState cancellationState() const noexcept {
            return static_cast<CancellationState>(detail::getCancellationState(m_raw));
        }
        [[nodiscard]] constexpr uint64_t cancellationDepth() const noexcept {
            return detail::getCancellationDepth(m_raw);
        }
        [[nodiscard]] constexpr StateBuilder with() const noexcept;

        constexpr StateWord& operator=(uint64_t raw) noexcept {
            m_raw = raw;
            return *this;
        }
        constexpr StateWord& operator=(StateBuilder const& builder) noexcept;

    private:
        uint64_t m_raw{};
    };

    class StateBuilder {
    public:
        constexpr StateBuilder() noexcept = default;
        explicit constexpr StateBuilder(uint64_t raw) noexcept : m_raw(raw) {}
        explicit constexpr StateBuilder(StateWord const& state) noexcept
            : m_raw(static_cast<uint64_t const&>(state)) {}
        explicit constexpr StateBuilder(ExecutionState state) noexcept
            : m_raw(static_cast<uint64_t>(state) & detail::EXECUTION_MASK) {}

        constexpr StateBuilder& setExecutionState(uint64_t state) noexcept {
            m_raw = detail::setExecutionState(m_raw, state);
            return *this;
        }
        constexpr StateBuilder& setExecutionState(ExecutionState state) noexcept {
            return setExecutionState(static_cast<uint64_t>(state));
        }
        constexpr StateBuilder& setCancellationState(CancellationState state) noexcept {
            m_raw = detail::setCancellationState(m_raw, state);
            return *this;
        }
        constexpr StateBuilder& setCancellationDepth(uint64_t depth) noexcept {
            m_raw = detail::setCancellationDepth(m_raw, depth);
            return *this;
        }
        constexpr bool tryIncrementCancellationDepth() noexcept {
            const uint64_t depth = detail::getCancellationDepth(m_raw);
            if (depth == detail::MAX_CANCELLATION_DEPTH) return false;
            m_raw = detail::setCancellationDepth(m_raw, depth + 1);
            return true;
        }
        constexpr bool tryDecrementCancellationDepth() noexcept {
            const uint64_t depth = detail::getCancellationDepth(m_raw);
            if (depth == 0) return false;
            m_raw = detail::setCancellationDepth(m_raw, depth - 1);
            return true;
        }
        constexpr StateBuilder& incrementEpoch() noexcept {
            m_raw = detail::incrementEpoch(m_raw);
            return *this;
        }

        constexpr operator uint64_t&() noexcept { return m_raw; }
        constexpr operator uint64_t const&() const noexcept { return m_raw; }
        constexpr operator StateWord() const noexcept { return StateWord{m_raw}; }

    private:
        uint64_t m_raw{};
    };

    [[nodiscard]] constexpr StateBuilder StateWord::with() const noexcept {
        return StateBuilder{*this};
    }

    constexpr StateWord& StateWord::operator=(StateBuilder const& builder) noexcept {
        m_raw = static_cast<uint64_t const&>(builder);
        return *this;
    }

}

#endif //SHUTTLE_ASYNC_TASK_STATE_HPP
