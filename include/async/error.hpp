#pragma once

#include <expected>
#include <string_view>

namespace shuttle::async {

    /**
     * @brief Errors that occur while creating, enqueuing, and executing asynchronous tasks.
     *
     * Errors are carried as `std::unexpected` in `Result`/`Status`; they are
     * distinct from task cancellation, which is represented by TaskStatus.
     */
    enum class Error {
        no_error = 0,
        /// Failed to allocate memory for an object or queue.
        allocation_failure = -1,
        /// A zero or otherwise invalid number of worker threads was provided.
        invalid_worker_count = -2,
        /// Failed to create an executor thread.
        worker_start_failed = -3,
        /// An empty or invalid coroutine handle was provided.
        invalid_coroutine_handle = -4,
        /// The executor has stopped and no longer accepts work.
        executor_stopped = -5,
        /// The executor queue rejected a task during enqueue.
        queue_enqueue_failed = -6,
        /// No executor was found for asynchronous launch or awaiting.
        executor_unavailable = -7,
        /// Failed to create the Windows I/O completion port.
        iocp_port_create_failed = -8,
        /// Failed to associate a handle with the I/O completion port.
        iocp_handle_association_failed = -9,
        /// Failed to post a control packet to the I/O completion port.
        iocp_post_failed = -10,
        /// A required argument was invalid.
        invalid_argument = -11,
        /// A file I/O request failed.
        io_operation_failed = -12
    };

    /**
     * @brief Non-exceptional completion status of an awaited task.
     */
    enum class TaskStatus {
        cancelled,
        allocation_failure,
        nested_run_blocking,
        timeout,
        timeout_unavailable
    };

    [[nodiscard]] constexpr std::string_view to_string(TaskStatus status) noexcept {
        switch (status) {
        case TaskStatus::cancelled: return "task cancelled";
        case TaskStatus::timeout: return "task timed out";
        case TaskStatus::timeout_unavailable: return "timeout unavailable";
        case TaskStatus::allocation_failure: return "allocation failure";
        case TaskStatus::nested_run_blocking: return "runBlocking cannot be called from a coroutine";
        }
        return "unknown task status";
    }

    /**
     * @brief Returns a short diagnostic name for an error.
     * @param error Error code.
     * @return A static string in English; `"unknown async error"` for an unknown value.
     */
    [[nodiscard]] constexpr std::string_view to_string(Error error) noexcept {
        switch (error) {
        case Error::allocation_failure: return "allocation failure";
        case Error::invalid_worker_count: return "invalid worker count";
        case Error::worker_start_failed: return "worker start failed";
        case Error::invalid_coroutine_handle: return "invalid coroutine handle";
        case Error::executor_stopped: return "executor stopped";
        case Error::queue_enqueue_failed: return "queue enqueue failed";
        case Error::executor_unavailable: return "executor unavailable";
        case Error::iocp_port_create_failed: return "IOCP port creation failed";
        case Error::iocp_handle_association_failed: return "IOCP handle association failed";
        case Error::iocp_post_failed: return "IOCP packet post failed";
        case Error::invalid_argument: return "invalid argument";
        case Error::io_operation_failed: return "I/O operation failed";
        }
        return "unknown async error";
    }

    /**
     * @brief Expected result containing either a value of type `T` or an `Error`.
     * @tparam T Type of the value on success.
     */
    template <typename T>
    using Result = std::expected<T, Error>;

    /// Result of an operation with no return value, or an `Error`.
    using Status = Result<void>;

}
