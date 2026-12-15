#pragma once

#include <atomic>
#include <cassert>
#include <concepts>
#include <cstdint>
#include <optional>
#include <utility>

namespace shuttle::async {

    template <typename T>
    class IntrusivePtr;

    template<typename T>
    class IntrusiveRefCounted {
        static constexpr std::uint32_t DELETED_BIT = std::uint32_t{1} << 31;
        static constexpr std::uint32_t COUNTER_MASK = ~DELETED_BIT;

    public:
        IntrusiveRefCounted() noexcept = default;
        IntrusiveRefCounted(IntrusiveRefCounted const&) = delete;
        IntrusiveRefCounted& operator=(IntrusiveRefCounted const&) = delete;

    protected:
        ~IntrusiveRefCounted() = default;

        /// Override to destroy the object and return its storage to a pool.
        void destroySelf() noexcept {
            delete static_cast<T*>(this);
        }

    private:
        [[nodiscard]] bool tryAcquireStrongRef() noexcept {
            std::uint32_t current = m_refCount.load(std::memory_order_relaxed);
            while ((current & DELETED_BIT) == 0) {
                if ((current & COUNTER_MASK) == COUNTER_MASK) {
                    return false;
                }
                if (m_refCount.compare_exchange_weak(
                        current,
                        current + 1,
                        std::memory_order_acq_rel,
                        std::memory_order_relaxed)) {
                    return true;
                }
            }
            return false;
        }

        [[nodiscard]] bool tryCloneStrongRef() noexcept {
            std::uint32_t current = m_refCount.load(std::memory_order_relaxed);
            while ((current & COUNTER_MASK) != 0) {
                if ((current & COUNTER_MASK) == COUNTER_MASK) {
                    return false;
                }
                if (m_refCount.compare_exchange_weak(
                        current,
                        current + 1,
                        std::memory_order_acq_rel,
                        std::memory_order_relaxed)) {
                    return true;
                }
            }
            return false;
        }

        void releaseStrongRef() noexcept {
            std::uint32_t const previous =
                m_refCount.fetch_sub(1, std::memory_order_acq_rel);
            assert((previous & COUNTER_MASK) != 0);
            if ((previous & DELETED_BIT) != 0
                && (previous & COUNTER_MASK) == 1) {
                destroySelf();
            }
        }

        void releaseOwner() noexcept {
            std::uint32_t const previous =
                m_refCount.fetch_or(DELETED_BIT, std::memory_order_acq_rel);
            assert((previous & DELETED_BIT) == 0);
            if ((previous & COUNTER_MASK) == 0) {
                destroySelf();
            }
        }

        template <typename>
        friend class IntrusivePtr;
        template <typename>
        friend class IntrusiveStrongRef;

        std::atomic<std::uint32_t> m_refCount{0};
    };

    template <typename T>
    class IntrusiveStrongRef {
    public:
        IntrusiveStrongRef() noexcept = default;

        ~IntrusiveStrongRef() noexcept {
            reset();
        }

        IntrusiveStrongRef(IntrusiveStrongRef const&) = delete;
        IntrusiveStrongRef& operator=(IntrusiveStrongRef const&) = delete;

        IntrusiveStrongRef(IntrusiveStrongRef&& other) noexcept
            : m_object{std::exchange(other.m_object, nullptr)} {}

        template <typename U>
            requires std::derived_from<U, T>
        IntrusiveStrongRef(IntrusiveStrongRef<U>&& other) noexcept
            : m_object{std::exchange(other.m_object, nullptr)} {}

        IntrusiveStrongRef& operator=(IntrusiveStrongRef&& other) noexcept {
            if (this != &other) {
                reset();
                m_object = std::exchange(other.m_object, nullptr);
            }
            return *this;
        }

        void reset() noexcept {
            if (auto* object = std::exchange(m_object, nullptr)) {
                object->releaseStrongRef();
            }
        }

        [[nodiscard]] T* get() const noexcept { return static_cast<T*>(m_object); }
        [[nodiscard]] T& operator*() const noexcept { return static_cast<T&>(*m_object); }
        [[nodiscard]] T* operator->() const noexcept { return static_cast<T*>(m_object); }
        [[nodiscard]] explicit operator bool() const noexcept {
            return m_object != nullptr;
        }
        

        [[nodiscard]] std::optional<IntrusiveStrongRef> tryClone() const noexcept {
            if (m_object && m_object->tryCloneStrongRef()) {
                return IntrusiveStrongRef{m_object};
            }
            return std::nullopt;
        }

    private:
        template <typename U>
        friend class IntrusivePtr;
        template <typename U>
        friend class IntrusiveStrongRef;

        explicit IntrusiveStrongRef(T* object) noexcept
            : m_object{object} {}

        IntrusiveRefCounted<T>* m_object{nullptr};
    };

    template <typename T>
    class IntrusivePtr {
    public:
        IntrusivePtr() noexcept = default;

        template <typename U = T, typename... Args>
            requires std::derived_from<U, T>
                && std::derived_from<U, IntrusiveRefCounted<T>>
        [[nodiscard]] static IntrusivePtr make(Args&&... args) {
            return IntrusivePtr{new U(std::forward<Args>(args)...)};
        }

        /// Takes unique owner responsibility for an object with no existing owner.
        /// The object must remain alive and unowned until this call.
        [[nodiscard]] static IntrusivePtr adopt(T* object) noexcept {
            return IntrusivePtr{object};
        }

        ~IntrusivePtr() noexcept {
            reset();
        }

        IntrusivePtr(IntrusivePtr const&) = delete;
        IntrusivePtr& operator=(IntrusivePtr const&) = delete;

        IntrusivePtr(IntrusivePtr&& other) noexcept
            : m_object{std::exchange(other.m_object, nullptr)} {}

        template <typename U>
            requires std::derived_from<U, T>
        IntrusivePtr(IntrusivePtr<U>&& other) noexcept
            : m_object{std::exchange(other.m_object, nullptr)} {}

        IntrusivePtr& operator=(IntrusivePtr&& other) noexcept {
            if (this != &other) {
                reset();
                m_object = std::exchange(other.m_object, nullptr);
            }
            return *this;
        }

        void reset() noexcept {
            if (auto* object = std::exchange(m_object, nullptr)) {
                object->releaseOwner();
            }
        }

        [[nodiscard]] std::optional<IntrusiveStrongRef<T>>
        tryGetStrongRef() noexcept {
            if (m_object && m_object->tryAcquireStrongRef()) {
                return IntrusiveStrongRef<T>{m_object};
            }
            return std::nullopt;
        }

        [[nodiscard]] T* get() noexcept { return static_cast<T*>(m_object); }
        [[nodiscard]] T const* get() const noexcept { return static_cast<T const*>(m_object); }
        [[nodiscard]] T& operator*() const noexcept { return *static_cast<T*>(m_object); }
        [[nodiscard]] T* operator->() const noexcept { return static_cast<T*>(m_object); }
        [[nodiscard]] explicit operator bool() const noexcept {
            return m_object != nullptr;
        }

    private:
        template <typename>
        friend class IntrusivePtr;

        explicit IntrusivePtr(T* object) noexcept
            : m_object{object} {}

        IntrusiveRefCounted<T>* m_object{nullptr};
    };

} // namespace shuttle::async
