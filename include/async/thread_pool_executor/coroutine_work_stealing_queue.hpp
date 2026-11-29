#pragma once

#include <atomic>
#include <coroutine>
#include <cstdint>
#include <new> // Для корректного hardware_destructive_interference_size

#include <async/detail/coroutine_frame_stack.hpp>

namespace shuttle::async {
    /**
     * @brief Bounded Chase–Lev deque for coroutine handles.
     *
     * Only the deque owner calls try_push/pop; other threads may concurrently
     * call steal. The queue does not own coroutine frames, it only transfers
     * handles. Capacity is fixed, and push returns false when the queue is full.
     *
     * @tparam LogSize Base-2 logarithm of the capacity; must be in [1, 30).
     */
    template <size_t LogSize = 12>
    class CoroutineWorkStealingQueue {
        static_assert(LogSize > 0 && LogSize < 31);

        static constexpr size_t BufferSize = size_t{1} << LogSize;
        static constexpr size_t BufferMask = BufferSize - 1;

        // Разносим атомики по разным кэш-линиям, чтобы Хозяин и Вор не блокировали друг друга на уровне L1/L2
        alignas(64) std::atomic<int64_t> _top {0};
        alignas(64) std::atomic<int64_t> _bottom {0};

        // Буфер выравниваем отдельно
        alignas(64) std::atomic<std::coroutine_handle<>> m_handles[BufferSize];
        alignas(64) std::atomic<detail::CoroutineFrameStack*> m_stacks[BufferSize];

    public:
        /// Creates an empty deque with fixed capacity.
        CoroutineWorkStealingQueue() = default;
        /// Copying the queue is disabled because of its atomic state.
        CoroutineWorkStealingQueue(const CoroutineWorkStealingQueue&) = delete;
        CoroutineWorkStealingQueue& operator=(const CoroutineWorkStealingQueue&) = delete;
        /// Moves the internal state; moving an active queue is unsafe.
        CoroutineWorkStealingQueue(CoroutineWorkStealingQueue&&) = default;
        CoroutineWorkStealingQueue& operator = (CoroutineWorkStealingQueue&&) = default;

        /// @return The queue's fixed capacity, in elements.
        static constexpr size_t capacity() noexcept {
            return BufferSize;
        }

        /**
         * @brief Approximate estimate of the number of available elements.
         * @return Non-negative difference between bottom and top at the time of reading.
         * @note Concurrent modifications may make this an instantaneous, approximate snapshot.
         */
        [[nodiscard]] size_t size() const noexcept {
            // Используем acquire для чтения top, чтобы гарантировать корректный размер из других потоков
            const int64_t top = _top.load(std::memory_order_acquire);
            const int64_t bottom = _bottom.load(std::memory_order_relaxed);
            return static_cast<size_t>(bottom >= top ? bottom - top : 0);
        }

        /// @return true if the instantaneous size snapshot is zero.
        [[nodiscard]] bool empty() const noexcept {
            return size() == 0;
        }

        /**
         * @brief Adds a handle at the back of the queue (owner only).
         * @param handle Coroutine handle; ownership of the frame is not transferred.
         * @return false if the queue is full; otherwise, true.
         */
        bool try_push(detail::CoroutineWorkItem item) noexcept {
            const int64_t bottom = _bottom.load(std::memory_order_relaxed);
            // Тор читается с relaxed, так как его актуальность критична только при переполнении,
            // но для строгости алгоритма Чейза-Лева здесь лучше использовать acquire.
            const int64_t top = _top.load(std::memory_order_acquire);

            if (static_cast<size_t>(bottom - top) >= BufferSize) {
                return false; // Очередь переполнена
            }

            const size_t index = static_cast<size_t>(bottom) & BufferMask;
            m_stacks[index].store(item.stack, std::memory_order_relaxed);
            m_handles[index].store(item.coroutine, std::memory_order_relaxed);

            // release гарантирует, что запись хэндла в буфер завершится ДО того, как обновится _bottom
            _bottom.store(bottom + 1, std::memory_order_release);
            return true;
        }

        /**
         * @brief Removes the newest handle from the back of the queue (owner only).
         * @return Task handle, or an empty handle if the queue is empty or a thief
         *         has already taken the item.
         */
        detail::CoroutineWorkItem pop() noexcept {
            int64_t bottom = _bottom.load(std::memory_order_relaxed) - 1;
            _bottom.store(bottom, std::memory_order_relaxed);

            // КРИТИЧЕСКИЙ БАРЬЕР: Предотвращает переупорядочивание Store(_bottom) и Load(_top) процессором
            std::atomic_thread_fence(std::memory_order_seq_cst);

            int64_t top = _top.load(std::memory_order_relaxed);

            if (top <= bottom) {
                const size_t index = static_cast<size_t>(bottom) & BufferMask;
                detail::CoroutineWorkItem item{
                    m_handles[index].load(std::memory_order_relaxed),
                    m_stacks[index].load(std::memory_order_relaxed)};
                if (top == bottom) {
                    // Последняя задача в очереди: конкурируем за нее с ворами через CAS
                    if (!_top.compare_exchange_strong(
                        top, top + 1,
                        std::memory_order_seq_cst,
                        std::memory_order_relaxed
                    )) {
                        item = {}; // Вор оказался быстрее
                    }
                    _bottom.store(bottom + 1, std::memory_order_relaxed);
                }
                return item;
            }

            _bottom.store(bottom + 1, std::memory_order_relaxed);
            return {};
        }

        /**
         * @brief Attempts to take the oldest handle from the front of the queue.
         * @return Task handle, or an empty handle if the queue is empty or a race occurs.
         * @note Thread safety: may be called by multiple competing thieves.
         */
        detail::CoroutineWorkItem steal() noexcept {
            // КРИТИЧЕСКОЕ ИСПРАВЛЕНИЕ: Барьер seq_cst ДОЛЖЕН стоять перед чтением _top вором,
            // чтобы синхронизировать память с методом pop() хозяина.
            int64_t top = _top.load(std::memory_order_seq_cst);
            const int64_t bottom = _bottom.load(std::memory_order_acquire);

            if (top < bottom) {
                const size_t index = static_cast<size_t>(top) & BufferMask;
                detail::CoroutineWorkItem item{
                    m_handles[index].load(std::memory_order_relaxed),
                    m_stacks[index].load(std::memory_order_relaxed)};

                // Пытаемся атомарно сдвинуть top
                if (!_top.compare_exchange_strong(
                    top, top + 1,
                    std::memory_order_seq_cst,
                    std::memory_order_relaxed
                )) {
                    return {}; // Другой вор успел раньше
                }
                return item;
            }

            return {};
        }
    };
}  // namespace shuttle::async
