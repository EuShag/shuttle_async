/**
 * @file async_runtime.hpp
 * @brief Platform-independent runtime interface and owning facade.
 */

#ifndef SHUTTLE_ASYNC_I_ASYNC_RUNTIME_HPP
#define SHUTTLE_ASYNC_I_ASYNC_RUNTIME_HPP
#include <cstdint>
#include <filesystem>
#include <atomic>
#include <chrono>
#include <utility>

#include <async/async_io.hpp>
#include <async/error.hpp>
#include <async/intrusive_ptr.hpp>
#include <async/i_executor.hpp>

namespace shuttle::async {

    namespace win32 {
        class IocpDispatcher;
    }

    class IAsyncRuntimeOperation : public IntrusiveRefCounted {
    public:
        enum class State : std::uint8_t {
            created,
            queued,
            running,
            pending,
            completed,
            failed,
            cancelled
        };

        [[nodiscard]] State state() const noexcept {
            return m_state.load(std::memory_order_acquire);
        }

        [[nodiscard]] Error error() const noexcept {
            return m_error.load(std::memory_order_acquire);
        }

        [[nodiscard]] std::uint32_t nativeError() const noexcept {
            return m_nativeError.load(std::memory_order_acquire);
        }

        virtual ~IAsyncRuntimeOperation() = default;

    protected:
        IAsyncRuntimeOperation() noexcept = default;

        /// Executes one short command on the IOCP thread.
        virtual void executeOnIocpThread(
            IntrusiveStrongRef<IAsyncRuntimeOperation> const& self) noexcept = 0;

        /// Handles an overlapped completion routed back by the IOCP dispatcher.
        virtual void handleIocpCompletion(
            std::uint32_t bytesTransferred,
            std::uint32_t error,
            void* overlapped) noexcept {
            static_cast<void>(bytesTransferred);
            static_cast<void>(error);
            static_cast<void>(overlapped);
        }

        /// Cancels an outstanding overlapped request during dispatcher shutdown.
        virtual void cancelPendingIo() noexcept {}

        /// Handles a one-shot timer after its deadline on the IOCP thread.
        virtual void handleTimer(bool runtimeStopping) noexcept {
            static_cast<void>(runtimeStopping);
        }
        [[nodiscard]] virtual bool isTimerCancelled() const noexcept {
            return false;
        }

        /// Marks an operation pending when it is waiting for an OS completion.
        void markPending() noexcept {
            State expected = State::running;
            static_cast<void>(m_state.compare_exchange_strong(
                expected, State::pending,
                std::memory_order_release, std::memory_order_relaxed));
        }

        /// Completes an operation from its IOCP-thread completion path.
        void markCompleted() noexcept {
            m_state.store(State::completed, std::memory_order_release);
        }

        void markFailed(Error error, std::uint32_t nativeError = 0) noexcept {
            m_error.store(error, std::memory_order_relaxed);
            m_nativeError.store(nativeError, std::memory_order_relaxed);
            m_state.store(State::failed, std::memory_order_release);
        }

        void markCancelled() noexcept {
            m_state.store(State::cancelled, std::memory_order_release);
        }

    private:
        friend class win32::IocpDispatcher;

        [[nodiscard]] bool markQueued() noexcept {
            State expected = State::created;
            return m_state.compare_exchange_strong(
                expected, State::queued,
                std::memory_order_acq_rel, std::memory_order_acquire);
        }

        void dispatchOnIocpThread(
            IntrusiveStrongRef<IAsyncRuntimeOperation> const& self) noexcept {
            State expected = State::queued;
            if (!m_state.compare_exchange_strong(
                    expected, State::running,
                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                return;
            }

            executeOnIocpThread(self);
            expected = State::running;
            static_cast<void>(m_state.compare_exchange_strong(
                expected, State::completed,
                std::memory_order_release, std::memory_order_relaxed));
        }

        void dispatchTimerOnIocpThread(bool runtimeStopping) noexcept {
            handleTimer(runtimeStopping);
        }

        std::atomic<State> m_state{State::created};
        std::atomic<Error> m_error{Error::no_error};
        std::atomic<std::uint32_t> m_nativeError{0};
    };

    class IAsyncRuntimeTimer : public IntrusiveRefCounted {
    public:
        virtual void cancel() noexcept = 0;
        virtual ~IAsyncRuntimeTimer() = default;
    };

    /**
     * @enum FileAccessMode
     * @brief Specifies the data access rights requested for the file.
     */
    enum class FileAccessMode {
        read_only,  ///< Request read-only access. Maps to GENERIC_READ.
        write_only, ///< Request write-only access. Maps to GENERIC_WRITE.
        read_write  ///< Request both read and write access. Maps to GENERIC_READ | GENERIC_WRITE.
    };

    /**
     * @enum FileDisposition
     * @brief Specifies the action to take on a file that exists or does not exist.
     */
    enum class FileDisposition {
        open_existing,    ///< Opens a file only if it already exists. Fails if the file does not exist.
        open_always,      ///< Opens a file if it exists. If it does not exist, a new file is created.
        create_new,       ///< Creates a new file. Fails if the file already exists.
        create_always,    ///< Creates a new file. If the file exists, it overwrites and truncates it.
        truncate_existing ///< Opens an existing file and truncates its size to zero bytes. Requires write access.
    };

    /**
     * @enum FileShareMode
     * @brief Defines the sharing mode of the file, controlling concurrent access by other processes.
     * @note This enum can be used as a bitmask.
     */
    enum class FileShareMode {
        none         = 0,       ///< Prevents other processes from opening the file if they request read, write, or delete access.
        share_read   = 1 << 0,  ///< Enables subsequent open operations on the file to request read access.
        share_write  = 1 << 1,  ///< Enables subsequent open operations on the file to request write access.
        share_delete = 1 << 2   ///< Enables subsequent open operations on the file to request delete access or renaming.
    };

    /**
     * @enum FileFlags
     * @brief Represents file system attributes and performance optimization flags.
     * @note This enum acts as a bitmask. Combine values using bitwise OR (|).
     */
    enum class FileFlags : unsigned int {
        none            = 0,       ///< Default behavior without any specific flags or attributes.

        // --- OS Attributes ---
        attribute_normal= 1 << 0,  ///< The file does not have other attributes set. Valid only when used alone.
        hidden          = 1 << 1,  ///< The file is hidden. It is not included in an ordinary directory listing.
        temporary       = 1 << 2,  ///< The file is being used for temporary storage. File systems avoid flushing data back to mass storage if possible.
        delete_on_close = 1 << 3,  ///< The file is deleted immediately after all of its handles are closed.

        // --- I/O Optimization Flags ---
        asynchronous    = 1 << 4,  ///< Enables asynchronous/overlapped I/O operations for the Win32 I/O completion port.
        sequential_scan = 1 << 5,  ///< Hints that access is intended to be sequential from beginning to end. Optimizes system read-ahead caching.
        random_access   = 1 << 6,  ///< Hints that access is intended to be random. Disables aggressive system read-ahead caching.
        write_through   = 1 << 7,  ///< Forces the system to write through any intermediate cache and go directly to the physical storage.
        no_buffering    = 1 << 8   ///< Disables system-level caching. Requires sector-aligned buffers and transfer sizes.
    };

    // --- Bitmask Operator Overloads for C++20 Clean Usage ---

    /**
     * @brief Bitwise OR operator for combining FileShareMode flags.
     */
    constexpr FileShareMode operator|(FileShareMode a, FileShareMode b) {
        return static_cast<FileShareMode>(static_cast<int>(a) | static_cast<int>(b));
    }

    /**
     * @brief Bitwise AND operator for checking FileShareMode flags.
     */
    constexpr FileShareMode operator&(FileShareMode a, FileShareMode b) {
        return static_cast<FileShareMode>(static_cast<int>(a) & static_cast<int>(b));
    }

    /**
     * @brief Bitwise OR operator for combining FileFlags.
     */
    constexpr FileFlags operator|(FileFlags a, FileFlags b) {
        return static_cast<FileFlags>(static_cast<unsigned int>(a) | static_cast<unsigned int>(b));
    }

    /**
     * @brief Bitwise AND operator for checking FileFlags.
     */
    constexpr FileFlags operator&(FileFlags a, FileFlags b) {
        return static_cast<FileFlags>(static_cast<unsigned int>(a) & static_cast<unsigned int>(b));
    }

    /**
     * @struct FileOptions
     * @brief Aggregates configurations, access rights, and flags required to open or create a file.
     *
     * This structure leverages C++20 designated initializers for clean, readable, and
     * highly customizable file creation/opening calls.
     */
    struct FileOptions {
        /**
         * @brief Requested data access rights for the file.
         * @details Defaults to FileAccessMode::read_only.
         */
        FileAccessMode access = FileAccessMode::read_only;

        /**
         * @brief Action to take depending on whether the file already exists.
         * @details Defaults to FileDisposition::open_existing.
         */
        FileDisposition disposition = FileDisposition::open_existing;

        /**
         * @brief Concurrency sharing rules that control access for other processes.
         * @details Defaults to FileShareMode::share_read, allowing others to read concurrently.
         */
        FileShareMode share = FileShareMode::share_read;

        /**
         * @brief Low-level system attributes and hardware/kernel I/O optimization flags.
         * @details Defaults to FileFlags::attribute_normal. Can be combined using bitwise OR (|).
         */
        FileFlags flags = FileFlags::attribute_normal;
    };

    class IEvent {
    public:
        virtual ~IEvent() = default;

        // Сбросить событие в несигнальное состояние
        virtual void reset() = 0;

        // Взвести событие (перевести в сигнальное состояние с CPU)
        virtual void signal() = 0;

        // Возвращает сырой системный хэндл (HANDLE для Win32, fd для Linux)
        // Метод константный, не бросает исключений и гарантирует возврат числа
        [[nodiscard]] uint64_t getNativeHandle() const noexcept { return m_nativeHandle; }

    protected:
        // Конструктор по умолчанию доступен только классам-наследникам
        IEvent() noexcept = default;

        // Позволяет конкретной реализации (например, Win32Event) записать хэндл при создании
        explicit IEvent(uint64_t nativeHandle) noexcept : m_nativeHandle(nativeHandle) {}

        // Поле открыто для записи только для наследников интерфейса
        uint64_t m_nativeHandle{ 0 };
    };


    class IAsyncRuntime : public IntrusiveRefCounted {
    public:
        using TimerCallback = void (*)(void*) noexcept;
        enum class TimerShutdownPolicy : std::uint8_t {
            cancel,
            invoke_callback
        };

        /// Returns the runtime-owned background executor; valid until shutdown.
        [[nodiscard]] virtual IExecutor* getThreadPoolExecutor() noexcept = 0;
        /// Returns the host-owned main-thread executor; the host must outlive the runtime.
        [[nodiscard]] virtual IExecutor* getMainExecutor() noexcept = 0;

        /// Creates a nonsignaled manual-reset event. The caller owns the returned
        /// object and must delete it. Returns nullptr if creation fails.
        [[nodiscard]] virtual IEvent* getEvent() noexcept {
            return nullptr;
        }

        /// Synchronously opens or creates a file and returns its asynchronous
        /// wrapper. The call may block; file read/write calls start I/O immediately
        /// and return IoTask objects whose results may be awaited.
        [[nodiscard]] virtual std::expected<AsyncFile, RuntimeResultCode> createFile(
            std::filesystem::path const& path,
            FileOptions const& options = {}) noexcept {
            static_cast<void>(path);
            static_cast<void>(options);
            return std::unexpected(RuntimeResultCode::not_supported);
        }

        /// Starts a one-shot timer. The returned task can be ignored or awaited.
        [[nodiscard]] virtual IoTask<void> setTimer(
            std::chrono::milliseconds duration) noexcept {
            static_cast<void>(duration);
            return IoTask<void>{RuntimeResultCode::not_supported};
        }

        /// Schedules a short callback on the IOCP thread at the given deadline.
        /// The callback must not block. Its context must remain valid until the
        /// callback has returned or cancellation has prevented it from starting.
        [[nodiscard]] virtual Result<IntrusivePtr<IAsyncRuntimeTimer>> setTimer(
            std::chrono::milliseconds duration,
            TimerCallback callback,
            void* context,
            IntrusiveStrongRef<IntrusiveRefCounted> contextLifetime = {},
            TimerShutdownPolicy shutdownPolicy = TimerShutdownPolicy::cancel) noexcept {
            static_cast<void>(duration);
            static_cast<void>(callback);
            static_cast<void>(context);
            static_cast<void>(contextLifetime);
            static_cast<void>(shutdownPolicy);
            return std::unexpected(Error::executor_unavailable);
        }

        /// Starts waiting for an event immediately. The event must remain alive
        /// until the wait has completed or cancellation has taken effect.
        [[nodiscard]] virtual IoTask<void> waitEvent(IEvent const& event) noexcept {
            static_cast<void>(event);
            return IoTask<void>{RuntimeResultCode::not_supported};
        }

        /// Queues a heap-owned operation for execution on the IOCP thread.
        [[nodiscard]] virtual Status postOperation(
            IntrusivePtr<IAsyncRuntimeOperation>& operation) noexcept = 0;

        /// Associates an overlapped OS handle with the I/O completion port.
        [[nodiscard]] virtual Result<IntrusivePtr<IAsyncRuntimeOperation>>
        associateIoHandle(
            std::uintptr_t nativeHandle,
            std::uintptr_t completionKey) noexcept = 0;

        /// Stops I/O dispatch and the owned background executor.
        /// Must not be called from the IOCP callback thread.
        [[nodiscard]] virtual Status shutdown() noexcept = 0;
        virtual ~IAsyncRuntime() = default;
    };

    class AsyncRuntime final {
    public:
        explicit AsyncRuntime(IntrusivePtr<IAsyncRuntime>&& ptr) noexcept
            : m_ptr{std::move(ptr)} {}

        AsyncRuntime(AsyncRuntime const&) = delete;
        AsyncRuntime& operator=(AsyncRuntime const&) = delete;
        AsyncRuntime(AsyncRuntime&&) noexcept = default;
        AsyncRuntime& operator=(AsyncRuntime&&) noexcept = default;

        [[nodiscard]] IExecutor* getThreadPoolExecutor() noexcept {
            return m_ptr ? m_ptr->getThreadPoolExecutor() : nullptr;
        }

        [[nodiscard]] IExecutor* getMainExecutor() noexcept {
            return m_ptr ? m_ptr->getMainExecutor() : nullptr;
        }

        [[nodiscard]] IEvent* getEvent() noexcept {
            return m_ptr ? m_ptr->getEvent() : nullptr;
        }

        [[nodiscard]] IAsyncRuntime* getRuntime() noexcept {
            return m_ptr.get();
        }

        [[nodiscard]] std::expected<AsyncFile, RuntimeResultCode> createFile(
            std::filesystem::path const& path,
            FileOptions const& options = {}) noexcept {
            return m_ptr
                ? m_ptr->createFile(path, options)
                : std::expected<AsyncFile, RuntimeResultCode>{
                    std::unexpected(RuntimeResultCode::runtime_stopped)};
        }

        [[nodiscard]] IoTask<void> setTimer(
            std::chrono::milliseconds duration) noexcept {
            return m_ptr
                ? m_ptr->setTimer(duration)
                : IoTask<void>{RuntimeResultCode::runtime_stopped};
        }

        [[nodiscard]] IoTask<void> delay(
            std::chrono::milliseconds duration) noexcept {
            return setTimer(duration);
        }

        [[nodiscard]] Result<IntrusivePtr<IAsyncRuntimeTimer>> setTimer(
            std::chrono::milliseconds duration,
            IAsyncRuntime::TimerCallback callback,
            void* context,
            IntrusiveStrongRef<IntrusiveRefCounted> contextLifetime = {},
            IAsyncRuntime::TimerShutdownPolicy shutdownPolicy =
                IAsyncRuntime::TimerShutdownPolicy::cancel) noexcept {
            return m_ptr
                ? m_ptr->setTimer(
                    duration,
                    callback,
                    context,
                    std::move(contextLifetime),
                    shutdownPolicy)
                : Result<IntrusivePtr<IAsyncRuntimeTimer>>{
                    std::unexpected(Error::executor_stopped)};
        }

        [[nodiscard]] IoTask<void> waitEvent(IEvent const& event) noexcept {
            return m_ptr
                ? m_ptr->waitEvent(event)
                : IoTask<void>{RuntimeResultCode::runtime_stopped};
        }

        [[nodiscard]] Status postOperation(
            IntrusivePtr<IAsyncRuntimeOperation>& operation) noexcept {
            if (!m_ptr) {
                return std::unexpected(Error::executor_stopped);
            }
            return m_ptr->postOperation(operation);
        }

        [[nodiscard]] Result<IntrusivePtr<IAsyncRuntimeOperation>>
        associateIoHandle(
            std::uintptr_t nativeHandle,
            std::uintptr_t completionKey) noexcept {
            if (!m_ptr) {
                return std::unexpected(Error::executor_stopped);
            }
            return m_ptr->associateIoHandle(nativeHandle, completionKey);
        }

        [[nodiscard]] Status shutdown() noexcept {
            return m_ptr
                ? m_ptr->shutdown()
                : Status{std::unexpected(Error::executor_stopped)};
        }

    private:
        IntrusivePtr<IAsyncRuntime> m_ptr;
    };

    [[nodiscard]] inline IoTask<void> delay(
        AsyncRuntime& runtime,
        std::chrono::milliseconds duration) noexcept {
        return runtime.delay(duration);
    }
}

#endif //SHUTTLE_ASYNC_I_ASYNC_RUNTIME_HPP
