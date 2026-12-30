// SPDX-License-Identifier: Apache-2.0
// Copyright 2025-2026  OtterStax

#pragma once

#include <cstdint>
#include <iterator>
#include <utility>
#include <vector>

namespace frontend {
    // A query text of several statements, run one after another: the engine takes one statement at a time. The
    // connection writes one buffer at a time, so the answers wait here and go out in one write behind the last
    // statement's, or behind the error that ends the text.
    struct statement_batch_t {
        std::vector<std::vector<uint8_t>> answers;
        // Statements follow the one being run.
        bool more{false};
        // A statement failed or closed the connection: those after it do not run.
        bool stopped{false};

        void stop() noexcept {
            more = false;
            stopped = true;
        }
        void keep(std::vector<std::vector<uint8_t>> packets) {
            answers.insert(answers.end(),
                           std::make_move_iterator(packets.begin()),
                           std::make_move_iterator(packets.end()));
        }
        // The kept answers with `last` behind them.
        [[nodiscard]] std::vector<std::vector<uint8_t>> finish(std::vector<std::vector<uint8_t>> last) {
            keep(std::move(last));
            return std::exchange(answers, {});
        }
    };
} // namespace frontend
