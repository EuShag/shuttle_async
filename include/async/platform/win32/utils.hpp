//
// Created by Shagu on 30.10.2026.
//

#ifndef SHUTTLE_ASYNC_UTILS_HPP
#define SHUTTLE_ASYNC_UTILS_HPP
#include <utility>

#include "async/runtime_result_code.hpp"
#include <Windows.h>


#define CONST_CONTAINING_RECORD(address, type, field) \
    reinterpret_cast<type*>(                          \
        reinterpret_cast<std::uintptr_t>(address) - offsetof(type, field) \
    )

namespace shuttle::async::win32 {
    [[nodiscard]] constexpr RuntimeResultCode mapWin32Error(DWORD win32Error) noexcept;

    /**
     * @brief Scope guard for safe Windows HANDLE cleanup during initialization.
     */
    class RaiiFile {
    public:
        explicit RaiiFile(HANDLE hFile) noexcept : m_hFile{hFile} {}

        ~RaiiFile() {
            if (m_hFile && m_hFile != INVALID_HANDLE_VALUE) {
                ::CloseHandle(m_hFile);
            }
        }

        // Move-only semantics
        RaiiFile(const RaiiFile&) = delete;
        RaiiFile& operator=(const RaiiFile&) = delete;
        RaiiFile(RaiiFile&& other) noexcept : m_hFile{std::exchange(other.m_hFile, INVALID_HANDLE_VALUE)} { }

        /// @brief Disables the guard when the handle is successfully transferred to the owner.
        void dismiss() noexcept { m_hFile = INVALID_HANDLE_VALUE; }
        [[nodiscard]] HANDLE get() const noexcept { return m_hFile; }

    private:
        HANDLE m_hFile{INVALID_HANDLE_VALUE};
    };

}

#endif //SHUTTLE_ASYNC_UTILS_HPP
