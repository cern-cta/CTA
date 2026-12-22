/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */
#pragma once

// Would be nice to merge this with Attributes. However, at the moment the naming conventions are different
// Attributes uses dots for namespacing, logs use underscores
// Hopefully once we go to log schema 1.0.0 we can update the logs to also use the dots naming convention
namespace cta::semconv::log {

// -------------------- Attribute Keys --------------------

// https://opentelemetry.io/docs/specs/semconv/registry/attributes/exception/#exception-attributes
static constexpr const char* exceptionMessage = "exception_message";

// https://opentelemetry.io/docs/specs/semconv/registry/attributes/exception/#exception-attributes
static constexpr const char* exceptionType = "exception_type";

// https://opentelemetry.io/docs/specs/semconv/registry/attributes/error/#error-attributes
// Note that error_messages is deprecated and the recommendation is to use domain-specific error messages
static constexpr const char* errorMessage = "error_message";

// https://opentelemetry.io/docs/specs/semconv/registry/attributes/event/#event-name
static constexpr const char* eventName = "event_name";

namespace EventNameValues {
static constexpr const char* kProgramStarted = "program_started";
static constexpr const char* kProgramStopping = "program_stopping";
static constexpr const char* kProgramStarting = "program_starting";
static constexpr const char* kLivenessProbeFailed = "liveness_probe_failed";
static constexpr const char* kProgramStopped = "program_stopped";
static constexpr const char* kDriveDesiredUpAtStartup = "drive_desired_up_at_startup";
static constexpr const char* kTapeMountStatistics = "tape_mount_statistics";
static constexpr const char* kTapeDriveStatistics = "tape_drive_statistics";
static constexpr const char* kTapeVolumeStatistics = "tape_volume_statistics";
static constexpr const char* kTapeSessionFinished = "tape_session_finished";
static constexpr const char* kPuttingTapeDriveDown = "putting_tape_drive_down";
static constexpr const char* kPuttingTapeDriveUp = "putting_tape_drive_up";
}  // namespace EventNameValues

}  // namespace cta::semconv::log
