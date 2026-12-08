#define WIN32_LEAN_AND_MEAN
#include <windows.h>

#include <memory>
#include <string>
#include <vector>

namespace {

    using Handle = std::unique_ptr<void, decltype(&CloseHandle)>;

    std::wstring read_env(const wchar_t* name)
    {
        const DWORD size = GetEnvironmentVariableW(name, nullptr, 0);
        if (size == 0)
            return {};

        std::wstring value(size, L'\0');
        const DWORD length = GetEnvironmentVariableW(name, value.data(), size);
        if (length == 0 || length >= size)
            return {};

        value.resize(length);
        return value;
    }

    Handle duplicate_standard_handle(DWORD id)
    {
        const HANDLE original = GetStdHandle(id);
        if (original == nullptr || original == INVALID_HANDLE_VALUE)
            return Handle(nullptr, CloseHandle);

        const HANDLE self = GetCurrentProcess();
        HANDLE copy = nullptr;
        if (!DuplicateHandle(self, original, self, &copy,
            0, TRUE, DUPLICATE_SAME_ACCESS))
            return Handle(nullptr, CloseHandle);

        return Handle(copy, CloseHandle);
    }

}  // namespace

int WINAPI wWinMain(HINSTANCE, HINSTANCE, PWSTR raw_arguments, int)
{
    const std::wstring python = read_env(L"MINNY_ASKPASS_PYTHON");
    std::wstring command_line = read_env(L"MINNY_ASKPASS_COMMAND_LINE");
    if (python.empty() || command_line.empty() ||
        raw_arguments == nullptr || *raw_arguments == L'\0')
        return 1;

    command_line += L' ';
    command_line += raw_arguments;

    const bool notification = read_env(L"SSH_ASKPASS_PROMPT") == L"none";
    const auto output = duplicate_standard_handle(STD_OUTPUT_HANDLE);
    if (!notification && (!output || GetFileType(output.get()) != FILE_TYPE_PIPE))
        return 1;

    const auto error = duplicate_standard_handle(STD_ERROR_HANDLE);

    // The helper needs no input from SSH's stdin.
    SECURITY_ATTRIBUTES security{ sizeof(SECURITY_ATTRIBUTES), nullptr, TRUE };
    const HANDLE null_device = CreateFileW(
        L"NUL", GENERIC_READ | GENERIC_WRITE,
        FILE_SHARE_READ | FILE_SHARE_WRITE, &security,
        OPEN_EXISTING, 0, nullptr);
    if (null_device == INVALID_HANDLE_VALUE)
        return 1;
    const Handle null_handle(null_device, CloseHandle);

    STARTUPINFOEXW startup{};
    startup.StartupInfo.cb = sizeof(startup);
    startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    startup.StartupInfo.hStdInput = null_handle.get();
    startup.StartupInfo.hStdOutput = output ? output.get() : null_handle.get();
    startup.StartupInfo.hStdError = error ? error.get() : null_handle.get();

    // Limit inheritance to the handles used for the child's standard streams.
    HANDLE inherited[3] = { null_handle.get() };
    SIZE_T handle_count = 1;
    if (output)
        inherited[handle_count++] = output.get();
    if (error)
        inherited[handle_count++] = error.get();

    SIZE_T attribute_size = 0;
    InitializeProcThreadAttributeList(nullptr, 1, 0, &attribute_size);
    if (attribute_size == 0)
        return 1;

    std::vector<unsigned char> attribute_storage(attribute_size);
    startup.lpAttributeList = reinterpret_cast<LPPROC_THREAD_ATTRIBUTE_LIST>(
        attribute_storage.data());
    if (!InitializeProcThreadAttributeList(
        startup.lpAttributeList, 1, 0, &attribute_size))
        return 1;

    PROCESS_INFORMATION child{};
    const bool started =
        UpdateProcThreadAttribute(
            startup.lpAttributeList, 0, PROC_THREAD_ATTRIBUTE_HANDLE_LIST,
            inherited, handle_count * sizeof(HANDLE), nullptr, nullptr) &&
        CreateProcessW(
            python.c_str(), command_line.data(), nullptr, nullptr, TRUE,
            EXTENDED_STARTUPINFO_PRESENT, nullptr, nullptr,
            &startup.StartupInfo, &child);

    DeleteProcThreadAttributeList(startup.lpAttributeList);
    if (!started)
        return 1;

    const Handle process(child.hProcess, CloseHandle);
    CloseHandle(child.hThread);

    DWORD exit_code = 1;
    if (WaitForSingleObject(process.get(), INFINITE) != WAIT_OBJECT_0 ||
        !GetExitCodeProcess(process.get(), &exit_code))
        return 1;

    return static_cast<int>(exit_code);
}
