/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/process/threading/SubProcess.hpp"

#include "common/exception/Errnum.hpp"

#include <fcntl.h>
#include <iostream>
#include <memory>
#include <spawn.h>
#include <string.h>
#include <sys/signal.h>
#include <sys/wait.h>
#include <unistd.h>

namespace {

class ScopedPosixSpawnFileActions {
public:
  ScopedPosixSpawnFileActions() { ::posix_spawn_file_actions_init(&m_action); }

  ~ScopedPosixSpawnFileActions() { ::posix_spawn_file_actions_destroy(&m_action); }

  ::posix_spawn_file_actions_t* actionPtr() { return &m_action; }

private:
  ::posix_spawn_file_actions_t m_action;
};

class ScopedPosixSpawnAttr {
public:
  ScopedPosixSpawnAttr() { ::posix_spawnattr_init(&m_attr); }

  ~ScopedPosixSpawnAttr() { ::posix_spawnattr_destroy(&m_attr); }

  ::posix_spawnattr_t* attrPtr() { return &m_attr; }

private:
  ::posix_spawnattr_t m_attr;
};

}  // namespace

namespace cta::threading {

SubProcess::SubProcess(const std::string& executable,
                       const std::list<std::string>& argv,
                       const std::string& stdinInput) {
  // Sanity check
  if (argv.size() < 1) {
    throw exception::Exception("In Subprocess::Subprocess: not enough elements in argv");
  }
  // Prepare the pipes for the child's stdout and stderr (stdin will be closed)
  const size_t readSide = 0;
  const size_t writeSide = 1;
  int stdoutPipe[2];
  int stderrPipe[2];
  int stdinPipe[2];
  exception::Errnum::throwOnNonZero(::pipe2(stdoutPipe, O_NONBLOCK),
                                    "In Subprocess::Subprocess failed to create the stdout pipe");
  exception::Errnum::throwOnNonZero(::pipe2(stderrPipe, O_NONBLOCK),
                                    "In Subprocess::Subprocess failed to create the stderr pipe");
  exception::Errnum::throwOnNonZero(::pipe2(stdinPipe, O_NONBLOCK),
                                    "In Subprocess::Subprocess failed to create the stdin pipe");
  // Prepare the actions to be taken on file descriptors
  ScopedPosixSpawnFileActions fileActions;
  // We will be the child process. Close the read sides of the pipes.
  exception::Errnum::throwOnReturnedErrno(
    posix_spawn_file_actions_addclose(fileActions.actionPtr(), stdoutPipe[readSide]),
    "In Subprocess::Subprocess(): failed to posix_spawn_file_actions_addclose() (1)");
  exception::Errnum::throwOnReturnedErrno(
    posix_spawn_file_actions_addclose(fileActions.actionPtr(), stderrPipe[readSide]),
    "In Subprocess::Subprocess(): failed to posix_spawn_file_actions_addclose() (2)");
  // We close the write side of the stdinPipe: the child does not write in it
  exception::Errnum::throwOnReturnedErrno(
    posix_spawn_file_actions_addclose(fileActions.actionPtr(), stdinPipe[writeSide]),
    "In Subprocess::Subprocess(): failed to posix_spawn_file_actions_addclose() (3)");
  //Rewire the stdout and stderr to the pipes.
  exception::Errnum::throwOnReturnedErrno(
    posix_spawn_file_actions_adddup2(fileActions.actionPtr(), stdoutPipe[writeSide], STDOUT_FILENO),
    "In Subprocess::Subprocess(): failed to posix_spawn_file_actions_adddup2() (1)");
  exception::Errnum::throwOnReturnedErrno(
    posix_spawn_file_actions_adddup2(fileActions.actionPtr(), stderrPipe[writeSide], STDERR_FILENO),
    "In Subprocess::Subprocess(): failed to posix_spawn_file_actions_adddup2() (2)");
  //Rewiring the read side of the stdin pipe to stdin
  exception::Errnum::throwOnReturnedErrno(
    posix_spawn_file_actions_adddup2(fileActions.actionPtr(), stdinPipe[readSide], STDIN_FILENO),
    "In Subprocess::Subprocess(): failed to posix_spawn_file_actions_adddup2() (3)");
  // Close the now duplicated pipe file descriptors
  exception::Errnum::throwOnReturnedErrno(
    posix_spawn_file_actions_addclose(fileActions.actionPtr(), stdoutPipe[writeSide]),
    "In Subprocess::Subprocess(): failed to posix_spawn_file_actions_addclose() (4)");
  exception::Errnum::throwOnReturnedErrno(
    posix_spawn_file_actions_addclose(fileActions.actionPtr(), stderrPipe[writeSide]),
    "In Subprocess::Subprocess(): failed to posix_spawn_file_actions_addclose() (5)");
  exception::Errnum::throwOnReturnedErrno(
    posix_spawn_file_actions_addclose(fileActions.actionPtr(), stdinPipe[readSide]),
    "In Subprocess::Subprocess(): failed to posix_spawn_file_actions_addclose() (6)");

  // And finally spawn the subprocess
  // Prepare the spawn attributes (we need vfork)
  ScopedPosixSpawnAttr attr;
  exception::Errnum::throwOnReturnedErrno(posix_spawnattr_setflags(attr.attrPtr(), POSIX_SPAWN_USEVFORK),
                                          "In Subprocess::Subprocess(): failed to posix_spawnattr_setflags()");
  {
    auto cargv = std::make_unique<char*[]>(argv.size() + 1);
    size_t index = 0;
    std::list<std::unique_ptr<char, void (*)(char*)>> cargvStrings;
    for (auto a = argv.cbegin(); a != argv.cend(); a++) {
      cargv[index] = ::strdup(a->c_str());
      std::unique_ptr<char, void (*)(char*)> upStr(cargv[index], [](char* s) { ::free(s); });
      cargvStrings.emplace_back(std::move(upStr));
      index++;
    }
    cargv[argv.size()] = nullptr;
    int spawnRc =
      ::posix_spawnp(&m_child, executable.c_str(), fileActions.actionPtr(), attr.attrPtr(), cargv.get(), ::environ);
    exception::Errnum::throwOnReturnedErrno(spawnRc, "In Subprocess::Subprocess failed to posix_spawn()");
  }
  // We are the parent process.
  // close the readSide of stdin pipe as we are going to write to the subprocess stdin
  //Send input to child stdin
  //Write data to child stdin
  // Retry interrupted and partial writes; the child may close its input early.
  size_t written = 0;
  while (written < stdinInput.size()) {
    const auto count = ::write(stdinPipe[writeSide], stdinInput.data() + written, stdinInput.size() - written);
    if (count < 0 && errno == EINTR) {
      continue;
    }
    if (count <= 0) {
      break;
    }
    written += static_cast<size_t>(count);
  }
  //Close stdin
  ::close(stdinPipe[writeSide]);
  ::close(stdinPipe[readSide]);
  //Close the write sides of pipes.
  ::close(stdoutPipe[writeSide]);
  ::close(stderrPipe[writeSide]);
  m_stdoutFd = stdoutPipe[readSide];
  m_stderrFd = stderrPipe[readSide];
}

void SubProcess::kill(int signal) const {
  ::kill(m_child, signal);
}

int SubProcess::exitValue() const {
  if (!m_childComplete) {
    throw exception::Exception("In Subprocess::exitValue: child process not waited for");
  }
  return WEXITSTATUS(m_childStatus);
}

bool SubProcess::wasKilled() const {
  if (!m_childComplete) {
    throw exception::Exception("In Subprocess::wasKilled: child process not waited for");
  }
  return WIFSIGNALED(m_childStatus);
}

int SubProcess::killSignal() const {
  if (!m_childComplete) {
    throw exception::Exception("In Subprocess::killSignal: child process not waited for");
  }
  return WTERMSIG(m_childStatus);
}

void SubProcess::wait() {
  ::waitpid(m_child, &m_childStatus, 0);
  char buff[1000];
  int rc;
  while (0 < (rc = ::read(m_stdoutFd, buff, sizeof(buff)))) {
    m_stdout.append(buff, rc);
  }
  ::close(m_stdoutFd);
  while (0 < (rc = ::read(m_stderrFd, buff, sizeof(buff)))) {
    m_stderr.append(buff, rc);
  }
  ::close(m_stderrFd);
  m_childComplete = true;
}

std::string SubProcess::stdout() {
  if (!m_childComplete) {
    throw exception::Exception("In Subprocess::stdout: child process not waited for");
  }
  return m_stdout;
}

std::string SubProcess::stderr() {
  if (!m_childComplete) {
    throw exception::Exception("In Subprocess::stderr: child process not waited for");
  }
  return m_stderr;
}

SubProcess::~SubProcess() {
  if (!m_childComplete) {
    this->kill(SIGKILL);
    this->wait();
  }
}

}  // namespace cta::threading
