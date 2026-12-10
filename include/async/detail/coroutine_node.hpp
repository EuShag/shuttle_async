#ifndef SHUTTLE_ASYNC_DETAIL_COROUTINE_NODE_HPP
#define SHUTTLE_ASYNC_DETAIL_COROUTINE_NODE_HPP

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <coroutine>
#include <cstdint>
#include <cstring>
#include <limits>
#include <new>
#include <utility>

#include <async/mi_allocator.hpp>
#include <async/task_state.hpp>

namespace shuttle::async::detail {

    // Per-coroutine execution state; frame memory is allocated separately.
    class CoroutineNode {
        struct Header {
            static constexpr uint64_t MAGIC_VALUE = 0x53485554544C4652ULL;

            uint64_t magic{MAGIC_VALUE};
            CoroutineNode* node{};
            void* allocation{};
            std::size_t frameSize{};
        };

    public:
        using ResultReleaseCallback = void (*)(void*) noexcept;
        using CompletionCallback = void (*)(void*, TaskControlBlockBase*) noexcept;

        [[nodiscard]] static void* allocateForCoroutine(
            std::size_t size,
            std::size_t alignment) noexcept {
            alignment = std::max(alignment, alignof(Header));
            if (!isValidAlignment(alignment)) return nullptr;
            return allocateFrame(size, alignment);
        }

        [[nodiscard]] static void* allocateForCoroutine(
            std::size_t size,
            std::align_val_t alignment) noexcept {
            return allocateForCoroutine(
                size, static_cast<std::size_t>(alignment));
        }

        static void deallocateCoroutineFrame(void* frame) noexcept {
            if (!frame) return;
            auto* header = reinterpret_cast<Header*>(
                static_cast<std::byte*>(frame) - sizeof(Header));
            assert(header->magic == Header::MAGIC_VALUE &&
                "Coroutine frame was not allocated by CoroutineNode");

            CoroutineNode* const node = header->node;
            void* const allocation = header->allocation;
            header->magic = 0;
            deallocateBytes(allocation);
            node->destroy();
        }

        [[nodiscard]] static CoroutineNode* nodeForFrame(void* frame) noexcept {
            if (!frame) return nullptr;

            auto* const frameBytes = static_cast<std::byte*>(frame);
#if defined(_MSC_VER)
            // MSVC's coroutine-handle offset varies with the frame layout.
            constexpr std::size_t maxFramePrefix = 128;
#else
            constexpr std::size_t maxFramePrefix = 0;
#endif
            for (std::size_t offset = sizeof(Header);
                 offset <= sizeof(Header) + maxFramePrefix;
                 offset += alignof(Header)) {
                auto* const headerBytes = frameBytes - offset;
                uint64_t magic{};
                std::memcpy(&magic, headerBytes, sizeof(magic));
                if (magic != Header::MAGIC_VALUE) continue;

                auto* const header = reinterpret_cast<Header*>(headerBytes);
                const auto* const allocationFrame =
                    reinterpret_cast<std::byte*>(header + 1);
                const auto frameOffset = frameBytes - allocationFrame;
                if (frameOffset < 0 ||
                    static_cast<std::size_t>(frameOffset) >= header->frameSize) {
                    continue;
                }
                return header->node;
            }

            assert(false &&
                "Coroutine frame was not allocated by CoroutineNode");
            return nullptr;
        }

        void setActiveCoroutine(std::coroutine_handle<> handle) noexcept {
            m_activeHandle.store(handle ? handle.address() : nullptr, std::memory_order_release);
        }

        [[nodiscard]] std::coroutine_handle<> activeCoroutine() const noexcept {
            void* const address = m_activeHandle.load(std::memory_order_acquire);
            return address ? std::coroutine_handle<>::from_address(address) : std::coroutine_handle<>{};
        }

        [[nodiscard]] bool tryAcquireReference() noexcept;
        void releaseReference() noexcept;
        void resumeAndReleaseReference() noexcept;

        void setResultReleaseCallback(void* context, ResultReleaseCallback callback) noexcept {
            m_resultContext.store(context, std::memory_order_relaxed);
            m_resultReleaseCallback.store(callback, std::memory_order_release);
        }

        void setCompletionCallback(void* context, CompletionCallback callback) noexcept {
            m_completionContext.store(context, std::memory_order_relaxed);
            m_completionCallback.store(callback, std::memory_order_release);
        }

        void notifyCompletion() noexcept;

        void clearResultReleaseCallback() noexcept {
            m_resultReleaseCallback.store(nullptr, std::memory_order_release);
            m_resultContext.store(nullptr, std::memory_order_relaxed);
        }

        void releaseAcquiredResult() noexcept {
            const auto callback = m_resultReleaseCallback.exchange(nullptr, std::memory_order_acq_rel);
            if (callback) {
                void* const context = m_resultContext.exchange(nullptr, std::memory_order_relaxed);
                callback(context);
            }
        }

        void beginResultRelease() noexcept {
            m_resultReleaseGuards.fetch_add(1, std::memory_order_acq_rel);
        }

        void endResultRelease() noexcept {
            if (m_resultReleaseGuards.fetch_sub(1, std::memory_order_release) == 1) {
                m_resultReleaseGuards.notify_all();
            }
        }

        void waitForResultRelease() const noexcept {
            uint32_t activeReleases = m_resultReleaseGuards.load(std::memory_order_acquire);
            while (activeReleases != 0) {
                m_resultReleaseGuards.wait(activeReleases, std::memory_order_acquire);
                activeReleases = m_resultReleaseGuards.load(std::memory_order_acquire);
            }
        }

        std::atomic<void*> m_activeHandle{};
        IExecutor* m_pExecutor{};
        std::atomic<void*> m_resultContext{};
        std::atomic<ResultReleaseCallback> m_resultReleaseCallback{};
        std::atomic<void*> m_completionContext{};
        std::atomic<CompletionCallback> m_completionCallback{};
        std::atomic_uint32_t m_resultReleaseGuards{};
        std::atomic<TaskControlBlockBase*> m_pOwner{};
        std::atomic<TaskControlBlockBase*> m_waitOwner{};
        std::atomic_uint64_t m_state{static_cast<uint64_t>(ExecutionState::Running)};

    private:
        CoroutineNode() noexcept = default;

        static bool isValidAlignment(std::size_t alignment) noexcept {
            return alignment != 0 && (alignment & (alignment - 1)) == 0;
        }

        static bool checkedAdd(
            std::size_t left,
            std::size_t right,
            std::size_t& result) noexcept {
            if (right > std::numeric_limits<std::size_t>::max() - left) return false;
            result = left + right;
            return true;
        }

        [[nodiscard]] static std::byte* alignPointer(
            std::byte* pointer,
            std::size_t alignment) noexcept {
            const auto address = reinterpret_cast<std::uintptr_t>(pointer);
            const auto aligned = (address + alignment - 1) & ~(alignment - 1);
            return reinterpret_cast<std::byte*>(aligned);
        }

        [[nodiscard]] static void* allocateFrame(
            std::size_t size,
            std::size_t alignment) noexcept {
            if (size == 0) size = 1;
            std::size_t required{};
            if (!checkedAdd(sizeof(Header), alignment - 1, required)
                || !checkedAdd(required, size, required)) {
                return nullptr;
            }

            void* nodeMemory = allocateBytes(sizeof(CoroutineNode), alignof(CoroutineNode));
            if (!nodeMemory) return nullptr;
            auto* const node = ::new (nodeMemory) CoroutineNode();
            void* const allocation = allocateBytes(
                required, std::max(alignment, alignof(Header)));
            if (!allocation) {
                node->destroy();
                return nullptr;
            }

            auto* const allocationBytes = static_cast<std::byte*>(allocation);
            std::byte* const frameAddress =
                alignPointer(allocationBytes + sizeof(Header), alignment);
            auto* const header = reinterpret_cast<Header*>(
                frameAddress - sizeof(Header));
            ::new (header) Header{
                Header::MAGIC_VALUE,
                node,
                allocation,
                size};
            return frameAddress;
        }

        void destroy() noexcept {
            this->~CoroutineNode();
            deallocateBytes(this);
        }

    };

    struct CoroutineWorkItem {
        std::coroutine_handle<> coroutine{};
    };

    [[nodiscard]] inline CoroutineWorkItem makeCoroutineWorkItem(
        std::coroutine_handle<> coroutine) noexcept {
        return {coroutine};
    }

    void resumeCoroutine(CoroutineWorkItem item) noexcept;

}

#endif
