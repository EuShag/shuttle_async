//
// Created by Shagu on 23.10.2026.
//

#ifndef SHUTTLE_ASYNC_ASYNC_IO_HPP
#define SHUTTLE_ASYNC_ASYNC_IO_HPP
#include <cstddef>
#include <expected>
#include <utility>

#include "intrusive_ptr.hpp"
#include "io_task.hpp"
#include "runtime_result_code.hpp"

namespace shuttle::async {

    class IAsyncFileToken;

    class IAsyncFileToken : public IntrusiveRefCounted {
    public:
        /// Starts the operation immediately and returns a task for observing its result.
        virtual std::expected<IoTask<std::size_t>, RuntimeResultCode> read(
            void* buffer,
            std::size_t size,
            std::size_t offset,
            IntrusiveStrongRef<IAsyncFileToken>&& ref) = 0;
        /// Starts the operation immediately and returns a task for observing its result.
        virtual std::expected<IoTask<std::size_t>, RuntimeResultCode> write(
            void const* buffer,
            std::size_t size,
            std::size_t offset,
            IntrusiveStrongRef<IAsyncFileToken>&& ref) = 0;
        virtual ~IAsyncFileToken() = default;
    };

    class AsyncFile {
    public:
        explicit AsyncFile(IntrusivePtr<IAsyncFileToken>&& owner) noexcept
            : m_fileToken{std::move(owner)} {}

        AsyncFile(AsyncFile&&) noexcept = default;

        AsyncFile(const AsyncFile&) = delete;
        AsyncFile& operator=(const AsyncFile&) = delete;

        ~AsyncFile() = default;

        /// Starts the read immediately; buffer memory must remain valid until
        /// the task result is ready, including after a cancellation request.
        /// offset is an absolute file offset;
        /// co_await is only needed to consume its result.
        std::expected<IoTask<std::size_t>, RuntimeResultCode> read(
            void* buffer,
            std::size_t size,
            std::size_t offset) {
            if (!m_fileToken) {
                return std::unexpected{RuntimeResultCode::cannot_open_file};
            }
            auto ref = m_fileToken.tryGetStrongRef();
            if (!ref) {
                return std::unexpected{RuntimeResultCode::cannot_open_file};
            }

            return m_fileToken->read(buffer, size, offset, std::move(*ref));
        }

        /// Starts the write immediately; buffer memory must remain valid until
        /// the task result is ready, including after a cancellation request.
        /// offset is an absolute file offset;
        /// co_await is only needed to consume its result.
        std::expected<IoTask<std::size_t>, RuntimeResultCode> write(
            void const* buffer,
            std::size_t size,
            std::size_t offset) {
            if (!m_fileToken) {
                return std::unexpected{RuntimeResultCode::cannot_open_file};
            }
            auto ref = m_fileToken.tryGetStrongRef();
            if (!ref) {
                return std::unexpected{RuntimeResultCode::cannot_open_file};
            }

            return m_fileToken->write(buffer, size, offset, std::move(*ref));
        }

    private:
        IntrusivePtr<IAsyncFileToken> m_fileToken;
    };
}

#endif //SHUTTLE_ASYNC_ASYNC_IO_HPP
