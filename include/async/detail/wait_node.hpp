#ifndef SHUTTLE_ASYNC_DETAIL_WAIT_NODE_HPP
#define SHUTTLE_ASYNC_DETAIL_WAIT_NODE_HPP

#include <atomic>
#include <cassert>
#include <cstdint>
#include <new>
#include <optional>
#include <type_traits>
#include <utility>

#include <async/detail/coroutine_frame_stack.hpp>
#include <async/task_state.hpp>

namespace shuttle::async::detail {

    template<typename Derived>
    class WaitNodeCore {
    public:
        enum class Phase : uint32_t {
            Waiting,
            Notifying,
            Notified,
            Closed,
            Invalidated
        };

        class ProducerRef;

        class AwaiterRef {
        public:
            AwaiterRef() noexcept = default;
            AwaiterRef(AwaiterRef const&) = delete;
            AwaiterRef& operator=(AwaiterRef const&) = delete;

            AwaiterRef(AwaiterRef&& other) noexcept
                : m_node(std::exchange(other.m_node, nullptr)) {}

            AwaiterRef& operator=(AwaiterRef&& other) noexcept {
                if (this != &other) {
                    reset();
                    m_node = std::exchange(other.m_node, nullptr);
                }
                return *this;
            }

            ~AwaiterRef() {
                reset();
            }

            [[nodiscard]] explicit operator bool() const noexcept {
                return m_node != nullptr;
            }

            [[nodiscard]] Derived* get() const noexcept {
                return m_node;
            }

            void attachWaitReference() noexcept {
                assert(m_node != nullptr);
                m_node->attachWaitReference();
            }

            [[nodiscard]] ProducerRef acquireProducer() const noexcept;

            [[nodiscard]] Phase phase() const noexcept {
                return m_node ? m_node->phase() : Phase::Invalidated;
            }

            [[nodiscard]] bool isClosed() const noexcept {
                return phase() == Phase::Closed;
            }

            [[nodiscard]] auto takeResultToken()
                requires requires(Derived& node) { node.takeResultToken(); }
            {
                assert(m_node != nullptr);
                return m_node->takeResultToken();
            }

            void reset() noexcept {
                if (auto* node = std::exchange(m_node, nullptr)) {
                    node->invalidateAwaiter();
                }
            }

        private:
            explicit AwaiterRef(Derived* node) noexcept
                : m_node(node) {}

            Derived* m_node{};

            friend class WaitNodeCore;
        };

        class ProducerRef {
        public:
            ProducerRef() noexcept = default;
            ProducerRef(ProducerRef const&) = delete;
            ProducerRef& operator=(ProducerRef const&) = delete;

            ProducerRef(ProducerRef&& other) noexcept
                : m_node(std::exchange(other.m_node, nullptr)) {}

            ProducerRef& operator=(ProducerRef&& other) noexcept {
                if (this != &other) {
                    reset();
                    m_node = std::exchange(other.m_node, nullptr);
                }
                return *this;
            }

            ~ProducerRef() {
                reset();
            }

            [[nodiscard]] explicit operator bool() const noexcept {
                return m_node != nullptr;
            }

            [[nodiscard]] Derived* get() const noexcept {
                return m_node;
            }

            [[nodiscard]] bool tryNotify() noexcept
                requires requires(Derived& node) { node.tryNotify(); }
            {
                return m_node && m_node->tryNotify();
            }

            template<typename Token>
            [[nodiscard]] bool tryNotify(Token&& token) noexcept
                requires requires(Derived& node, Token&& value) {
                    node.tryNotify(std::forward<Token>(value));
                }
            {
                return m_node && m_node->tryNotify(std::forward<Token>(token));
            }

            void notifyClosed() noexcept {
                if (m_node) m_node->notifyClosed();
            }

            void reset() noexcept {
                if (auto* node = std::exchange(m_node, nullptr)) {
                    node->releaseProducer();
                }
            }

            [[nodiscard]] Derived* release() noexcept {
                return std::exchange(m_node, nullptr);
            }

            [[nodiscard]] static ProducerRef adopt(Derived* node) noexcept {
                return ProducerRef{node};
            }

        private:
            explicit ProducerRef(Derived* node) noexcept
                : m_node(node) {}

            Derived* m_node{};

            friend class WaitNodeCore;
        };

        [[nodiscard]] static AwaiterRef create(
            CoroutineFrameStack& waiterStack) noexcept {
            auto* node = new (std::nothrow) Derived{waiterStack};
            return AwaiterRef{node};
        }

        [[nodiscard]] Phase phase() const noexcept {
            return getPhase(m_control.load(std::memory_order_acquire));
        }

    protected:
        explicit WaitNodeCore(CoroutineFrameStack& waiterStack) noexcept
            : m_waiterStack(&waiterStack),
              m_control(AWAITER_ACTIVE | encodePhase(Phase::Waiting)) {}

        ~WaitNodeCore() = default;

        [[nodiscard]] bool beginNotification() noexcept {
            uint32_t current = m_control.load(std::memory_order_acquire);
            while (true) {
                if ((current & PRODUCER_ACTIVE) == 0 ||
                    (current & AWAITER_ACTIVE) == 0 ||
                    getPhase(current) != Phase::Waiting) {
                    return false;
                }

                const uint32_t desired = withPhase(current, Phase::Notifying);
                if (m_control.compare_exchange_weak(
                    current, desired,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return true;
                }
            }
        }

        void finishNotification(Phase phase) noexcept {
            publishPhase(phase);
            m_waiterStack->resumeAndReleaseReference();
        }

        void notifyClosedImpl() noexcept {
            if (beginNotification()) {
                finishNotification(Phase::Closed);
            }
        }

    private:
        static constexpr uint32_t AWAITER_ACTIVE = 0x1U;
        static constexpr uint32_t PRODUCER_ACTIVE = 0x2U;
        static constexpr uint32_t OWNER_MASK = AWAITER_ACTIVE | PRODUCER_ACTIVE;
        static constexpr uint32_t PHASE_SHIFT = 2U;
        static constexpr uint32_t PHASE_MASK = 0x1CU;

        [[nodiscard]] static uint32_t encodePhase(Phase phase) noexcept {
            return static_cast<uint32_t>(phase) << PHASE_SHIFT;
        }

        [[nodiscard]] static Phase getPhase(uint32_t state) noexcept {
            return static_cast<Phase>((state & PHASE_MASK) >> PHASE_SHIFT);
        }

        [[nodiscard]] static uint32_t withPhase(uint32_t state, Phase phase) noexcept {
            return (state & ~PHASE_MASK) | encodePhase(phase);
        }

        void publishPhase(Phase phase) noexcept {
            uint32_t current = m_control.load(std::memory_order_acquire);
            while (!m_control.compare_exchange_weak(
                current, withPhase(current, phase),
                std::memory_order_acq_rel, std::memory_order_acquire)) {}
            m_control.notify_all();
        }

        void attachWaitReference() noexcept {
            m_waitReferenceAttached.store(true, std::memory_order_release);
        }

        [[nodiscard]] bool tryAcquireProducer() noexcept {
            uint32_t current = m_control.load(std::memory_order_acquire);
            while (true) {
                if ((current & OWNER_MASK) != AWAITER_ACTIVE ||
                    getPhase(current) != Phase::Waiting) {
                    return false;
                }
                if (m_control.compare_exchange_weak(
                    current, current | PRODUCER_ACTIVE,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return true;
                }
            }
        }

        void invalidateAwaiter() noexcept {
            uint32_t current = m_control.load(std::memory_order_acquire);
            while (true) {
                const Phase currentPhase = getPhase(current);
                if (currentPhase == Phase::Notifying) {
                    m_control.wait(current, std::memory_order_acquire);
                    current = m_control.load(std::memory_order_acquire);
                    continue;
                }
                if ((current & AWAITER_ACTIVE) == 0) return;

                const bool releaseWaitReference = currentPhase == Phase::Waiting;
                uint32_t desired = current & ~AWAITER_ACTIVE;
                if (releaseWaitReference) {
                    desired = withPhase(desired, Phase::Invalidated);
                }
                if (m_control.compare_exchange_weak(
                    current, desired,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                    if (releaseWaitReference &&
                        m_waitReferenceAttached.exchange(false, std::memory_order_acq_rel)) {
                        m_waiterStack->releaseReference();
                    }
                    releaseIfUnowned(desired);
                    return;
                }
            }
        }

        void releaseProducer() noexcept {
            const uint32_t previous = m_control.fetch_and(
                ~PRODUCER_ACTIVE, std::memory_order_acq_rel);
            assert((previous & PRODUCER_ACTIVE) != 0 &&
                "Producer reference released more than once");
            releaseIfUnowned(previous & ~PRODUCER_ACTIVE);
        }

        void releaseIfUnowned(uint32_t state) noexcept {
            if ((state & OWNER_MASK) == 0) {
                delete static_cast<Derived*>(this);
            }
        }

        CoroutineFrameStack* m_waiterStack{};
        std::atomic<uint32_t> m_control{};
        std::atomic<bool> m_waitReferenceAttached{};

        friend class AwaiterRef;
        friend class ProducerRef;
    };

    class WaitNode final
        : public IWaitNode,
          public WaitNodeCore<WaitNode> {
    public:
        explicit WaitNode(CoroutineFrameStack& waiterStack) noexcept
            : WaitNodeCore{waiterStack} {}

        [[nodiscard]] bool tryNotify() noexcept override {
            if (!beginNotification()) return false;
            finishNotification(Phase::Notified);
            return true;
        }

        void notifyClosed() noexcept override {
            notifyClosedImpl();
        }

    private:
        ~WaitNode() override = default;

        friend class WaitNodeCore<WaitNode>;
    };

    template<typename T>
    class ResultWaitNode final
        : public IResultWaitNode<T>,
          public WaitNodeCore<ResultWaitNode<T>> {
    public:
        using Phase = typename WaitNodeCore<ResultWaitNode<T>>::Phase;

        explicit ResultWaitNode(CoroutineFrameStack& waiterStack) noexcept
            : WaitNodeCore<ResultWaitNode<T>>{waiterStack} {}

        [[nodiscard]] bool tryNotify(ConsumeResultToken<T>&& token) noexcept override {
            if (!this->beginNotification()) return false;

            static_assert(std::is_nothrow_move_constructible_v<ConsumeResultToken<T>>);
            m_token.emplace(std::move(token));
            this->finishNotification(Phase::Notified);
            return true;
        }

        void notifyClosed() noexcept override {
            this->notifyClosedImpl();
        }

        [[nodiscard]] ConsumeResultToken<T> takeResultToken() {
            assert(this->phase() == Phase::Notified);
            assert(m_token.has_value());
            ConsumeResultToken<T> token{std::move(*m_token)};
            m_token.reset();
            return token;
        }

    private:
        std::optional<ConsumeResultToken<T>> m_token;

        ~ResultWaitNode() override = default;

        friend class WaitNodeCore<ResultWaitNode<T>>;
    };

    template<typename Derived>
    typename WaitNodeCore<Derived>::ProducerRef
    WaitNodeCore<Derived>::AwaiterRef::acquireProducer() const noexcept {
        if (!m_node || !m_node->tryAcquireProducer()) return {};
        return ProducerRef{m_node};
    }

}

#endif
