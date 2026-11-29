#pragma once

#include <cstddef>

#include <async/async_runtime.hpp>
#include <async/platform/win32/iocp_dispatcher.hpp>

namespace shuttle::async::win32 {

    /// Creates a runtime with a dedicated IOCP thread and a background pool.
    /// The main-thread executor remains owned by the host.
    class Win32AsyncRuntime final {
    public:
        [[nodiscard]] static Result<AsyncRuntime> create(
            IExecutor& mainExecutor,
            IocpDispatcher::CompletionHandler completionHandler) noexcept;

        [[nodiscard]] static Result<AsyncRuntime> create(
            IExecutor& mainExecutor,
            IocpDispatcher::CompletionHandler completionHandler,
            std::size_t workerCount) noexcept;
    };

}
