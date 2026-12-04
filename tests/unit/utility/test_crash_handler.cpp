// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#include "utility/crash_handler.hpp"
#include "utility/tsan_helper.hpp"

#include <catch2/catch_all.hpp>

#include <cstring>
#include <string>
#include <sys/wait.h>
#include <unistd.h>

// The handler runs in a forked child: a fatal signal is process-wide, and the
// test binary must keep serving. TSAN does not support fork, so there the case
// is skipped (the handler is exercised live against the server instead).
TEST_CASE("crash handler: a fatal signal leaves the signal and a backtrace on stderr") {
    if (TSAN_ENABLED) {
        SKIP("TSAN does not support fork");
    }

    int fds[2];
    REQUIRE(pipe(fds) == 0);

    const pid_t child = fork();
    REQUIRE(child >= 0);
    if (child == 0) {
        // The child: stderr into the pipe, the handler installed, then the fault.
        close(fds[0]);
        dup2(fds[1], STDERR_FILENO);
        close(fds[1]);
        otterstax::utility::install_crash_handler();
        raise(SIGSEGV);
        _exit(99); // the handler must not return
    }

    close(fds[1]);
    std::string output;
    char buf[4096];
    ssize_t n;
    while ((n = read(fds[0], buf, sizeof(buf))) > 0) {
        output.append(buf, static_cast<size_t>(n));
    }
    close(fds[0]);

    int status = 0;
    REQUIRE(waitpid(child, &status, 0) == child);
    INFO("child output: " << output);
    // The default disposition ended the child: the signal, not an exit code.
    REQUIRE(WIFSIGNALED(status));
    CHECK(WTERMSIG(status) == SIGSEGV);
    CHECK(output.find("fatal signal 11") != std::string::npos);
    CHECK(output.find("backtrace") != std::string::npos);
}
