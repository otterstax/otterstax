// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <execinfo.h>
#include <signal.h>
#include <unistd.h>

#include <initializer_list>

namespace otterstax::utility {

    namespace detail {
        // A fatal signal leaves evidence before the process dies: the signal
        // number and a backtrace on stderr, which the container log carries.
        // Without it a crash is an exit code and nothing else. Only
        // async-signal-safe calls here (write, backtrace_symbols_fd): no
        // allocation, no stdio, no logger.
        inline void crash_handler(int sig) {
            const auto emit = [](const char* data, size_t size) {
                ssize_t written = write(STDERR_FILENO, data, size);
                static_cast<void>(written);
            };
            static const char prefix[] = "\n=== otterstax: fatal signal ";
            static const char suffix[] = ", backtrace: ===\n";
            emit(prefix, sizeof(prefix) - 1);
            char digits[12];
            int n = 0;
            int value = sig;
            do {
                digits[n++] = static_cast<char>('0' + value % 10);
                value /= 10;
            } while (value > 0 && n < static_cast<int>(sizeof(digits)));
            while (n > 0) {
                emit(&digits[--n], 1);
            }
            emit(suffix, sizeof(suffix) - 1);
            void* frames[64];
            int count = backtrace(frames, 64);
            backtrace_symbols_fd(frames, count, STDERR_FILENO);
            // The default disposition ends the process as it would have:
            // exit status 128+signal, a core dump where one is enabled.
            signal(sig, SIG_DFL);
            raise(sig);
        }
    } // namespace detail

    inline void install_crash_handler() {
        struct sigaction action {};
        action.sa_handler = detail::crash_handler;
        sigemptyset(&action.sa_mask);
        action.sa_flags = SA_RESETHAND; // a second fault while handling dies at once
        for (int sig : {SIGSEGV, SIGABRT, SIGBUS, SIGFPE, SIGILL}) {
            sigaction(sig, &action, nullptr);
        }
    }

} // namespace otterstax::utility
