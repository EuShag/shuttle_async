#ifndef SHUTTLE_ASYNC_DETAIL_COROUTINE_FRAME_STACK_HPP
#define SHUTTLE_ASYNC_DETAIL_COROUTINE_FRAME_STACK_HPP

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

    class CoroutineFrameStack {
        struct Segment {
            Segment* previous{};
            std::size_t capacity{};
            std::size_t used{};
            alignas(std::max_align_t) std::byte storage[1];
        };

        struct Header {
            static constexpr uint64_t MAGIC_VALUE = 0x53485554544C4652ULL;

            uint64_t magic{MAGIC_VALUE};
            CoroutineFrameStack* stack{};
            Segment* segment{};
            Segment* previousSegment{};
            std::size_t previousUsed{};
            std::size_t allocationEnd{};
            std::size_t frameSize{};
        };

    public:
        using ResultReleaseCallback = void (*)(void*) noexcept;
        using CompletionCallback = void (*)(void*) noexcept;

        class ContextGuard {
        public:
            explicit ContextGuard(CoroutineFrameStack* stack) noexcept
                : m_previous(std::exchange(s_current, stack)),
                  m_previousDeferred(std::exchange(s_deferredLaunch, false)) {}

            ContextGuard(ContextGuard const&) = delete;
            ContextGuard& operator=(ContextGuard const&) = delete;

            ~ContextGuard() {
                s_current = m_previous;
                s_deferredLaunch = m_previousDeferred;
            }

        private:
            CoroutineFrameStack* m_previous;
            bool m_previousDeferred;
        };

        class DeferredLaunchGuard {
        public:
            DeferredLaunchGuard() noexcept
                : m_previous(std::exchange(s_deferredLaunch, true)) {}

            DeferredLaunchGuard(DeferredLaunchGuard const&) = delete;
            DeferredLaunchGuard& operator=(DeferredLaunchGuard const&) = delete;

            ~DeferredLaunchGuard() {
                s_deferredLaunch = m_previous;
            }

        private:
            bool m_previous;
        };

        [[nodiscard]] static void* allocateForCoroutine(
            std::size_t size,
            std::size_t alignment = alignof(std::max_align_t)) noexcept {
            alignment = std::max(alignment, alignof(Header));
            if (!isValidAlignment(alignment)) return nullptr;

            CoroutineFrameStack* stack = s_deferredLaunch ? nullptr : s_current;
            const bool ownsStack = stack == nullptr;
            if (ownsStack) {
                void* memory = allocateBytes(sizeof(CoroutineFrameStack), alignof(CoroutineFrameStack));
                if (!memory) return nullptr;
                stack = ::new (memory) CoroutineFrameStack();
            }

            void* frame = stack->allocate(size, alignment);
            if (!frame && ownsStack) stack->destroy();
            return frame;
        }

        [[nodiscard]] static void* allocateForCoroutine(
            std::size_t size,
            std::align_val_t alignment) noexcept {
            return allocateForCoroutine(size, static_cast<std::size_t>(alignment));
        }

        static void deallocateCoroutineFrame(void* frame) noexcept {
            if (!frame) return;
            auto* header = reinterpret_cast<Header*>(
                static_cast<std::byte*>(frame) - sizeof(Header));
            assert(header->magic == Header::MAGIC_VALUE &&
                "Coroutine frame was not allocated by CoroutineFrameStack");

            CoroutineFrameStack* const stack = header->stack;
            stack->deallocate(header);
            if (stack->m_frameCount.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                stack->destroy();
            }
        }

        [[nodiscard]] static CoroutineFrameStack* current() noexcept {
            return s_current;
        }

        static void clearCurrent() noexcept {
            s_current = nullptr;
            s_deferredLaunch = false;
        }

        [[nodiscard]] static CoroutineFrameStack* stackForFrame(void* frame) noexcept {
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
                return header->stack;
            }

            assert(false &&
                "Coroutine frame was not allocated by CoroutineFrameStack");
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
        std::atomic_uint64_t m_state{static_cast<uint64_t>(ExecutionState::Created)};

    private:
        static constexpr std::size_t DEFAULT_SEGMENT_SIZE = 16 * 1024;
        inline static thread_local CoroutineFrameStack* s_current{};
        inline static thread_local bool s_deferredLaunch{};

        CoroutineFrameStack() noexcept = default;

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

        [[nodiscard]] void* allocate(std::size_t size, std::size_t alignment) noexcept {
            if (size == 0) size = 1;
            std::size_t required{};
            if (!checkedAdd(sizeof(Header), alignment - 1, required) ||
                !checkedAdd(required, size, required)) {
                return nullptr;
            }

            Segment* segment = m_current;
            std::byte* frameAddress = nullptr;
            std::size_t allocationEnd{};
            if (segment) {
                frameAddress = alignPointer(segment->storage + segment->used + sizeof(Header), alignment);
                allocationEnd = static_cast<std::size_t>(
                    frameAddress + size - segment->storage);
            }
            if (!segment || allocationEnd > segment->capacity) {
                std::size_t capacity = std::max(DEFAULT_SEGMENT_SIZE, required);
                std::size_t allocationSize{};
                if (!checkedAdd(offsetof(Segment, storage), capacity, allocationSize)) {
                    return nullptr;
                }
                void* memory = allocateBytes(allocationSize, std::max(alignment, alignof(Segment)));
                if (!memory) return nullptr;

                segment = ::new (memory) Segment{};
                segment->previous = m_current;
                segment->capacity = capacity;
                segment->used = 0;
                m_current = segment;
                frameAddress = alignPointer(segment->storage + sizeof(Header), alignment);
                allocationEnd = static_cast<std::size_t>(
                    frameAddress + size - segment->storage);
                assert(allocationEnd <= segment->capacity);
            }

            auto* header = reinterpret_cast<Header*>(frameAddress - sizeof(Header));
            header->magic = Header::MAGIC_VALUE;
            header->stack = this;
            header->segment = segment;
            header->previousSegment = segment;
            header->previousUsed = segment->used;
            header->allocationEnd = allocationEnd;
            header->frameSize = size;
            segment->used = allocationEnd;
            m_frameCount.fetch_add(1, std::memory_order_relaxed);
            return frameAddress;
        }

        void deallocate(Header* header) noexcept {
            Segment* segment = header->segment;
            assert(segment == m_current && segment->used == header->allocationEnd &&
                "Coroutine frames must be destroyed in LIFO order");

            segment->used = header->previousUsed;
            header->magic = 0;
            if (segment->used == 0 && segment->previous) {
                m_current = segment->previous;
                deallocateBytes(segment);
            }
        }

        void destroy() noexcept {
            while (m_current) {
                Segment* previous = m_current->previous;
                deallocateBytes(m_current);
                m_current = previous;
            }
            this->~CoroutineFrameStack();
            deallocateBytes(this);
        }

        std::atomic_size_t m_frameCount{};
        Segment* m_current{};
        // Symmetric-transfer frames on this stack share one execution state.
    };

    struct CoroutineWorkItem {
        std::coroutine_handle<> coroutine{};
        CoroutineFrameStack* stack{};
    };

    [[nodiscard]] inline CoroutineWorkItem makeCoroutineWorkItem(
        std::coroutine_handle<> coroutine) noexcept {
        if (!coroutine || coroutine == std::noop_coroutine()) {
            return {coroutine, nullptr};
        }
        return {coroutine, CoroutineFrameStack::stackForFrame(coroutine.address())};
    }

    inline void resumeCoroutine(CoroutineWorkItem item) noexcept {
        if (!item.coroutine) return;
        if (item.stack) {
            CoroutineFrameStack::ContextGuard context{item.stack};
            item.coroutine.resume();
            item.stack->notifyCompletion();
            return;
        }
        item.coroutine.resume();
    }

}

#endif
