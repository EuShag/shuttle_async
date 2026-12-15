#ifndef SHUTTLE_ASYNC_TASK_CONTROL_BLOCK_BASE_HPP
#define SHUTTLE_ASYNC_TASK_CONTROL_BLOCK_BASE_HPP
#include <coroutine>
#include <optional>

#include "intrusive_ptr.hpp"
#include "new_version_task.hpp"
#include "task_state.hpp"

namespace shuttle::async {
    enum class ContinuationType {
        Transfer,
        Suspend
    };


    class TaskControlBlockBase : IntrusiveRefCounted<TaskControlBlockBase> {
    public:
        void onTransfer(std::coroutine_handle<> nextHandle) {
            m_transferHandle = nextHandle;
            m_continuationType = ContinuationType::Transfer;
        }
        void onSuspend(std::coroutine_handle<> selfHandle) {
            m_transferHandle = selfHandle;
            m_continuationType = ContinuationType::Suspend;
        }

        template<TaskResultProvider Provider>
        bool ready(Provider& provider, ConsumeResultToken& token) {
            if (token = provider.tryAcquireResult(); token.valid() &&
                StateWord::cancellationState(m_executionStateAtomic.load(std::memory_order_acquire)) == CancellationState::Cancelled) {
                return true;
            }
            return false;
        }

        template<TaskResultProvider Provider>
        bool shouldSuspend(Provider& provider, ConsumeResultToken& token) {
            while (true) {
                if (token = provider.tryAcquireResult(); token.valid()) {
                    return false;
                }

                StateWord currentState {m_executionStateAtomic.load(std::memory_order_acquire)};
                StateWord desiredState {m_executionStateAtomic.load(std::memory_order_acquire)};
                do {
                    assert(currentState.executionState() == ExecutionState::Ready &&
                        "TaskControlBlockBase::shouldSuspend: expected ExecutionState::Ready");

                    if (currentState.cancellationState() == CancellationState::Cancelled) {
                        return false;
                    }

                    desiredState = currentState.with().incrementEpoch().setExecutionState(ExecutionState::Pending);
                } while (!m_executionStateAtomic.compare_exchange_weak(
                    currentState,
                    desiredState,
                    std::memory_order_acq_rel,
                    std::memory_order_acquire));
                
            }
        }

        void operator()() {
            resume();
        }

        void resume() {
            if (m_transferHandle) {
                m_transferHandle.resume();
            }
            while (true) {
                switch (m_continuationType) {
                    case ContinuationType::Transfer: {
                        auto handle = std::exchange(m_transferHandle, nullptr);
                        if (handle) {
                            handle.resume();
                        }
                        break;
                    }
                    case ContinuationType::Suspend: {
                        return;
                    }
                }
            }
        }
    private:
        std::atomic_uint64_t m_executionStateAtomic{};
        std::atomic_uint64_t m_lifecycleStateAtomic{};
        ContinuationType m_continuationType{};
        std::coroutine_handle<> m_transferHandle{};

        virtual ~TaskControlBlockBase() = default;
    };

    template<typename T>
    class TaskControlBlock final : public TaskControlBlockBase {
    public:
        template<typename... Args>
        void emplaceResult(Args&&... args) {
            m_resultOpt.emplace(std::forward<Args>(args)...);
        }
    private:
        std::optional<T> m_resultOpt{};
    };

    template<>
    class TaskControlBlock<void> : public TaskControlBlockBase {};

}

#endif // SHUTTLE_ASYNC_TASK_CONTROL_BLOCK_BASE_HPP
