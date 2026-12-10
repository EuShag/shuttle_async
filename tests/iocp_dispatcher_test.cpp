#include <async/platform/win32/iocp_dispatcher.hpp>
#include <async/platform/win32/async_runtime.hpp>
#include <async/i_executor.hpp>
#include <async/blocking_context.hpp>

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <variant>

namespace {

    struct DispatcherState {
        std::atomic_size_t commandCount{0};
        std::mutex mutex;
        std::condition_variable condition;
        std::thread::id dispatcherThread;
        bool completionReceived{false};
        ULONG_PTR completionKey{0};
        DWORD bytesTransferred{0};
        DWORD completionError{ERROR_SUCCESS};
    };

    struct CompletionProbe {
        OVERLAPPED overlapped{};
        DispatcherState* state{};
    };

    void recordCompletion(
        ULONG_PTR completionKey,
        DWORD bytesTransferred,
        DWORD error,
        OVERLAPPED* overlapped) noexcept {
        auto* const probe = reinterpret_cast<CompletionProbe*>(overlapped);
        std::lock_guard lock{probe->state->mutex};
        probe->state->completionKey = completionKey;
        probe->state->bytesTransferred = bytesTransferred;
        probe->state->completionError = error;
        probe->state->dispatcherThread = std::this_thread::get_id();
        probe->state->completionReceived = true;
        probe->state->condition.notify_all();
    }

    struct CountCommand {
        DispatcherState* state{};
    };

    class CountingOperation final : public shuttle::async::IAsyncRuntimeOperation {
    public:
        using Payload = std::variant<CountCommand>;

        explicit CountingOperation(Payload payload) noexcept
            : m_payload{std::move(payload)} {}

    private:
        void executeOnIocpThread(
            shuttle::async::IntrusiveStrongRef<
                shuttle::async::IAsyncRuntimeOperation> const&) noexcept override {
            std::visit([](auto const& command) noexcept {
                command.state->commandCount.fetch_add(
                    1, std::memory_order_release);
                std::lock_guard lock{command.state->mutex};
                command.state->dispatcherThread = std::this_thread::get_id();
                command.state->condition.notify_all();
            }, m_payload);
        }

        Payload m_payload;
    };

    class MainExecutorStub final : public shuttle::async::IExecutor {
    public:
        [[nodiscard]] shuttle::async::Status execute(
            std::coroutine_handle<>) noexcept override {
            return {};
        }
    };

    class EventStub final : public shuttle::async::IEvent {
    public:
        explicit EventStub(bool initiallySignaled = false) noexcept
            : IEvent{static_cast<std::uint64_t>(reinterpret_cast<std::uintptr_t>(
                  ::CreateEventW(nullptr, TRUE, initiallySignaled, nullptr)))},
              m_handle{reinterpret_cast<HANDLE>(
                  static_cast<std::uintptr_t>(m_nativeHandle))} {}

        ~EventStub() override {
            if (m_handle) ::CloseHandle(m_handle);
        }

        void reset() override {
            static_cast<void>(::ResetEvent(m_handle));
        }

        void signal() override {
            static_cast<void>(::SetEvent(m_handle));
        }

    private:
        HANDLE m_handle{};
    };

    struct TimerProbe {
        std::atomic_size_t count{};
        std::thread::id threadId;
    };

    void recordTimerCallback(void* context) noexcept {
        auto* const probe = static_cast<TimerProbe*>(context);
        probe->threadId = std::this_thread::get_id();
        probe->count.fetch_add(1, std::memory_order_release);
    }

    shuttle::async::Task<std::expected<std::size_t,
        shuttle::async::RuntimeResultCode>> writeFile(
            shuttle::async::AsyncFile& file,
            char const* data,
            std::size_t size) {
        auto request = file.write(data, size, 0);
        if (!request) {
            co_return std::unexpected(request.error());
        }
        co_return co_await std::move(*request);
    }

    shuttle::async::Task<std::expected<std::string,
        shuttle::async::RuntimeResultCode>> readFile(
            shuttle::async::AsyncFile& file,
            std::size_t size) {
        std::string contents(size, '\0');
        auto request = file.read(contents.data(), contents.size(), 0);
        if (!request) {
            co_return std::unexpected(request.error());
        }
        auto result = co_await std::move(*request);
        if (!result) {
            co_return std::unexpected(result.error());
        }
        contents.resize(*result);
        co_return contents;
    }

    shuttle::async::Task<std::expected<std::size_t,
        shuttle::async::RuntimeResultCode>> awaitIoTask(
            shuttle::async::IoTask<std::size_t> task) {
        co_return co_await std::move(task);
    }

    shuttle::async::Task<std::expected<void,
            shuttle::async::RuntimeResultCode>> awaitDelay(
            shuttle::async::IoTask<void> task) {
            co_return co_await std::move(task);
    }

    shuttle::async::Task<int> delayedValue(
            shuttle::async::AsyncRuntime& runtime,
            std::chrono::milliseconds duration) {
            auto result = co_await shuttle::async::delay(runtime, duration);
            if (!result) {
                co_return -1;
            }
            co_return 42;
    }

    shuttle::async::Task<std::expected<int, shuttle::async::TaskStatus>> timeoutValue(
            shuttle::async::AsyncRuntime& runtime,
            std::chrono::milliseconds operationDuration,
            std::chrono::milliseconds timeoutDuration) {
            auto operation = delayedValue(runtime, operationDuration);
            co_return co_await shuttle::async::withTimeout(
                std::move(operation), timeoutDuration);
    }

    shuttle::async::Task<std::expected<void,
            shuttle::async::RuntimeResultCode>> timeoutDelay(
            shuttle::async::AsyncRuntime& runtime,
            std::chrono::milliseconds operationDuration,
            std::chrono::milliseconds timeoutDuration) {
            co_return co_await shuttle::async::withTimeout(
                shuttle::async::delay(runtime, operationDuration),
                timeoutDuration);
    }

    shuttle::async::Task<std::expected<void,
            shuttle::async::RuntimeResultCode>> timeoutEvent(
            shuttle::async::AsyncRuntime& runtime,
            shuttle::async::IEvent const& event,
            std::chrono::milliseconds timeoutDuration) {
            co_return co_await shuttle::async::withTimeout(
                runtime.waitEvent(event), timeoutDuration);
    }

    TEST(AsyncRuntimeTest, OwnsPoolAndIocpAndBorrowsMainExecutor) {
        MainExecutorStub mainExecutor;
        DispatcherState state;
        auto runtimeResult =
            shuttle::async::win32::Win32AsyncRuntime::create(
                mainExecutor, &recordCompletion, 1);
        ASSERT_TRUE(runtimeResult.has_value());
        auto runtime = std::move(*runtimeResult);

        EXPECT_NE(runtime.getThreadPoolExecutor(), nullptr);
        EXPECT_EQ(runtime.getMainExecutor(), &mainExecutor);
        auto fileResult = runtime.createFile({});
        ASSERT_FALSE(fileResult.has_value());
        EXPECT_EQ(
            fileResult.error(),
            shuttle::async::RuntimeResultCode::invalid_argument);

        auto timer = runtime.setTimer(std::chrono::milliseconds{1});
        auto timerAwaiter = std::move(timer).operator co_await();
        if (!timerAwaiter.await_ready()) {
            auto const suspended = timerAwaiter.await_suspend(
                std::noop_coroutine());
            EXPECT_TRUE(suspended);
            while (!timerAwaiter.await_ready()) {
                std::this_thread::yield();
            }
        }
        auto timerResult = timerAwaiter.await_resume();
        EXPECT_TRUE(timerResult.has_value());

        std::unique_ptr<shuttle::async::IEvent> event{runtime.getEvent()};
        ASSERT_NE(event, nullptr);
        ASSERT_NE(event->getNativeHandle(), 0u);
        auto wait = runtime.waitEvent(*event);
        std::thread signaler{[event = event.get()] {
            std::this_thread::sleep_for(std::chrono::milliseconds{20});
            event->signal();
        }};
        auto waitResult = shuttle::async::runBlocking(
            awaitDelay(std::move(wait)), runtime.getRuntime());
        signaler.join();
        ASSERT_TRUE(waitResult.has_value());
        EXPECT_TRUE(waitResult->has_value());

        EventStub unsignaledEvent;
        auto timedOut = shuttle::async::runBlocking(
            timeoutEvent(
                runtime,
                unsignaledEvent,
                std::chrono::milliseconds{5}),
            runtime.getRuntime());
        ASSERT_TRUE(timedOut.has_value());
        ASSERT_FALSE(timedOut->has_value());
        EXPECT_EQ(
            timedOut->error(),
            shuttle::async::RuntimeResultCode::wait_timeout);

        auto invalidHandle = runtime.associateIoHandle(0, 7);
        ASSERT_FALSE(invalidHandle.has_value());
        EXPECT_EQ(invalidHandle.error(), shuttle::async::Error::invalid_argument);
        auto operation =
            shuttle::async::IntrusivePtr<
                shuttle::async::IAsyncRuntimeOperation>::make<
                    CountingOperation>(CountCommand{&state});
        ASSERT_TRUE(runtime.postOperation(operation));

        {
            std::unique_lock lock{state.mutex};
            ASSERT_TRUE(state.condition.wait_for(
                lock,
                std::chrono::seconds{5},
                [&] {
                    return state.commandCount.load(std::memory_order_acquire) == 1;
                }));
            EXPECT_NE(state.dispatcherThread, std::this_thread::get_id());
        }
        auto const operationDeadline =
            std::chrono::steady_clock::now() + std::chrono::seconds{5};
        while (operation->state()
                != shuttle::async::IAsyncRuntimeOperation::State::completed
            && std::chrono::steady_clock::now() < operationDeadline) {
            std::this_thread::yield();
        }
        EXPECT_EQ(
            operation->state(),
            shuttle::async::IAsyncRuntimeOperation::State::completed);

        EXPECT_TRUE(runtime.shutdown());
        EXPECT_EQ(runtime.getThreadPoolExecutor(), nullptr);
        EXPECT_EQ(runtime.getMainExecutor(), nullptr);
        EXPECT_FALSE(runtime.postOperation(operation));
    }

    TEST(AsyncRuntimeTest, CallsTimerCallbackOnIocpThreadAndSupportsDelay) {
        MainExecutorStub mainExecutor;
        auto runtimeResult =
            shuttle::async::win32::Win32AsyncRuntime::create(
                mainExecutor, &recordCompletion, 1);
        ASSERT_TRUE(runtimeResult.has_value());
        auto runtime = std::move(*runtimeResult);

        TimerProbe probe;
        auto timer = runtime.setTimer(
            std::chrono::milliseconds{5},
            &recordTimerCallback,
            &probe);
        ASSERT_TRUE(timer.has_value());

        auto const deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds{5};
        while (probe.count.load(std::memory_order_acquire) == 0
            && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        ASSERT_EQ(probe.count.load(std::memory_order_acquire), 1u);
        EXPECT_NE(probe.threadId, std::this_thread::get_id());

        auto delayed = shuttle::async::runBlocking(
            awaitDelay(
                shuttle::async::delay(
                runtime, std::chrono::milliseconds{2})),
            runtime.getRuntime());
        ASSERT_TRUE(delayed.has_value());
        EXPECT_TRUE(delayed->has_value());
        EXPECT_TRUE(runtime.shutdown());
    }

    TEST(AsyncRuntimeTest, CancelledTimerIsSuppressedAndShutdownCompletesDelay) {
        MainExecutorStub mainExecutor;
        auto runtimeResult =
            shuttle::async::win32::Win32AsyncRuntime::create(
                mainExecutor, &recordCompletion, 1);
        ASSERT_TRUE(runtimeResult.has_value());
        auto runtime = std::move(*runtimeResult);

        TimerProbe probe;
        auto timer = runtime.setTimer(
            std::chrono::hours{1},
            &recordTimerCallback,
            &probe);
        ASSERT_TRUE(timer.has_value());
        (*timer)->cancel();

        auto pendingDelay = shuttle::async::delay(
            runtime, std::chrono::hours{1});
        ASSERT_TRUE(runtime.shutdown());

        auto result = shuttle::async::runBlocking(
            awaitDelay(std::move(pendingDelay)), runtime.getRuntime());
        ASSERT_TRUE(result.has_value());
        ASSERT_FALSE(result->has_value());
        EXPECT_EQ(
            result->error(),
            shuttle::async::RuntimeResultCode::runtime_stopped);
        EXPECT_EQ(probe.count.load(std::memory_order_acquire), 0u);
    }

    TEST(AsyncRuntimeTest, EventWaitCompletesOnRuntimeShutdown) {
        MainExecutorStub mainExecutor;
        auto runtimeResult =
            shuttle::async::win32::Win32AsyncRuntime::create(
                mainExecutor, &recordCompletion, 1);
        ASSERT_TRUE(runtimeResult.has_value());
        auto runtime = std::move(*runtimeResult);

        EventStub pendingEvent;
        ASSERT_NE(pendingEvent.getNativeHandle(), 0u);
        auto pendingWait = runtime.waitEvent(pendingEvent);
        ASSERT_TRUE(runtime.shutdown());

        auto result = shuttle::async::runBlocking(
            awaitDelay(std::move(pendingWait)), runtime.getRuntime());
        ASSERT_TRUE(result.has_value());
        ASSERT_FALSE(result->has_value());
        EXPECT_EQ(
            result->error(),
            shuttle::async::RuntimeResultCode::runtime_stopped);
    }

    TEST(AsyncRuntimeTest, AwaiterBuilderTimeoutCancelsAwaitedTask) {
        MainExecutorStub mainExecutor;
        auto runtimeResult =
            shuttle::async::win32::Win32AsyncRuntime::create(
                mainExecutor, &recordCompletion, 1);
        ASSERT_TRUE(runtimeResult.has_value());
        auto runtime = std::move(*runtimeResult);
        auto timedOut = shuttle::async::runBlocking(
            timeoutValue(
                runtime,
                std::chrono::milliseconds{30},
                std::chrono::milliseconds{1}),
            runtime.getRuntime());
        ASSERT_TRUE(timedOut.has_value());
        ASSERT_FALSE(timedOut->has_value());
        EXPECT_EQ(timedOut->error(), shuttle::async::TaskStatus::timeout);

        auto completed = shuttle::async::runBlocking(
            timeoutValue(
                runtime,
                std::chrono::milliseconds{1},
                std::chrono::milliseconds{100}),
            runtime.getRuntime());
        ASSERT_TRUE(completed.has_value());
        ASSERT_TRUE(completed->has_value());
        EXPECT_EQ(completed->value(), 42);
        auto ioTimedOut = shuttle::async::runBlocking(
            timeoutDelay(
                runtime,
                std::chrono::milliseconds{20},
                std::chrono::milliseconds{1}),
            runtime.getRuntime());
        ASSERT_TRUE(ioTimedOut.has_value());
        ASSERT_FALSE(ioTimedOut->has_value());
        EXPECT_EQ(
            ioTimedOut->error(),
            shuttle::async::RuntimeResultCode::wait_timeout);
        EXPECT_TRUE(runtime.shutdown());
    }

    TEST(AsyncRuntimeTest, RejectsInvalidConfiguration) {
        MainExecutorStub mainExecutor;
        auto nullHandlerResult =
            shuttle::async::win32::Win32AsyncRuntime::create(
                mainExecutor, nullptr, 1);
        ASSERT_FALSE(nullHandlerResult.has_value());
        EXPECT_EQ(
            nullHandlerResult.error(),
            shuttle::async::Error::invalid_argument);

        auto zeroWorkersResult =
            shuttle::async::win32::Win32AsyncRuntime::create(
                mainExecutor, &recordCompletion, 0);
        ASSERT_FALSE(zeroWorkersResult.has_value());
        EXPECT_EQ(
            zeroWorkersResult.error(),
            shuttle::async::Error::invalid_worker_count);
    }

    TEST(AsyncRuntimeTest, CreatesFileAndRunsOverlappedReadsAndWrites) {
        MainExecutorStub mainExecutor;
        auto runtimeResult =
            shuttle::async::win32::Win32AsyncRuntime::create(
                mainExecutor, &recordCompletion, 1);
        ASSERT_TRUE(runtimeResult.has_value());
        auto runtime = std::move(*runtimeResult);

        auto path = std::filesystem::temp_directory_path()
            / (L"shuttle_async_iocp_"
                + std::to_wstring(::GetCurrentProcessId())
                + L".bin");
        ::DeleteFileW(path.c_str());

        {
            shuttle::async::FileOptions options{
                .access = shuttle::async::FileAccessMode::read_write,
                .disposition = shuttle::async::FileDisposition::create_always};
            auto fileResult = runtime.createFile(path, options);
            ASSERT_TRUE(fileResult.has_value());
            auto file = std::move(*fileResult);

            auto written = shuttle::async::runBlocking(
                writeFile(file, "IOCP file", 9), runtime.getRuntime());
            ASSERT_TRUE(written.has_value());
            ASSERT_TRUE(written->has_value())
                << static_cast<std::int64_t>(written->error());
            EXPECT_EQ(**written, 9u);

            auto contents = shuttle::async::runBlocking(
                readFile(file, 32), runtime.getRuntime());
            ASSERT_TRUE(contents.has_value());
            ASSERT_TRUE(contents->has_value());
            EXPECT_EQ(**contents, "IOCP file");

            auto invalidRead = file.read(nullptr, 1, 0);
            ASSERT_FALSE(invalidRead.has_value());
            EXPECT_EQ(
                invalidRead.error(),
                shuttle::async::RuntimeResultCode::invalid_argument);

            char pendingBuffer{};
            auto pendingRead = file.read(&pendingBuffer, 1, 0);
            ASSERT_TRUE(pendingRead.has_value());
            EXPECT_TRUE(runtime.shutdown());
            auto pendingResult = shuttle::async::runBlocking(
                awaitIoTask(std::move(*pendingRead)), runtime.getRuntime());
            ASSERT_TRUE(pendingResult.has_value());
            if (pendingResult->has_value()) {
                EXPECT_EQ(pendingResult->value(), 1u);
            } else {
                EXPECT_EQ(
                    pendingResult->error(),
                    shuttle::async::RuntimeResultCode::operation_cancelled);
            }

            auto afterShutdown = file.read(nullptr, 0, 0);
            ASSERT_FALSE(afterShutdown.has_value());
            EXPECT_EQ(
                afterShutdown.error(),
                shuttle::async::RuntimeResultCode::runtime_stopped);
        }

        EXPECT_NE(::GetFileAttributesW(path.c_str()), INVALID_FILE_ATTRIBUTES);
        EXPECT_TRUE(::DeleteFileW(path.c_str()));
    }

    TEST(IocpDispatcherTest, DispatchesCompletionsAndMpscCommandsOnDedicatedThread) {
        DispatcherState state;
        auto dispatcherResult =
            shuttle::async::win32::IocpDispatcher::create(&recordCompletion);
        ASSERT_TRUE(dispatcherResult.has_value());
        auto dispatcher = std::move(*dispatcherResult);

        constexpr std::size_t producerCount = 4;
        constexpr std::size_t commandsPerProducer = 64;
        constexpr std::size_t expectedCommands =
            producerCount * commandsPerProducer;
        std::atomic_bool submissionFailed{false};
        std::array<std::jthread, producerCount> producers;

        for (auto& producer : producers) {
            producer = std::jthread{[&] {
                for (std::size_t i = 0; i < commandsPerProducer; ++i) {
                    auto operation =
                        shuttle::async::IntrusivePtr<
                            shuttle::async::IAsyncRuntimeOperation>::make<
                                CountingOperation>(CountCommand{&state});
                    if (!dispatcher->postOperation(operation)) {
                        submissionFailed.store(true, std::memory_order_release);
                        return;
                    }
                }
            }};
        }
        for (auto& producer : producers) {
            producer.join();
        }
        ASSERT_FALSE(submissionFailed.load(std::memory_order_acquire));

        {
            std::unique_lock lock{state.mutex};
            ASSERT_TRUE(state.condition.wait_for(
                lock,
                std::chrono::seconds{5},
                [&] {
                    return state.commandCount.load(std::memory_order_acquire)
                        == expectedCommands;
                }));
            EXPECT_NE(state.dispatcherThread, std::this_thread::get_id());
        }

        CompletionProbe probe{{}, &state};
        ASSERT_TRUE(dispatcher->postCompletionPacket(
            42, 17, &probe.overlapped));
        {
            std::unique_lock lock{state.mutex};
            ASSERT_TRUE(state.condition.wait_for(
                lock,
                std::chrono::seconds{5},
                [&] { return state.completionReceived; }));
            EXPECT_EQ(state.completionKey, 42);
            EXPECT_EQ(state.bytesTransferred, 17);
            EXPECT_EQ(state.completionError, ERROR_SUCCESS);
            EXPECT_NE(state.dispatcherThread, std::this_thread::get_id());
        }
        EXPECT_TRUE(dispatcher->shutdown());
        auto operation =
            shuttle::async::IntrusivePtr<
                shuttle::async::IAsyncRuntimeOperation>::make<
                    CountingOperation>(CountCommand{&state});
        EXPECT_FALSE(dispatcher->postOperation(operation));
    }

}
