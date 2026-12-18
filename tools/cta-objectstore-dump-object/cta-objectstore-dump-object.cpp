/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

/**
 * This program will create a VFS backend for the object store and populate
 * it with the minimum elements (the root entry). The program will then print out
 * the path the backend store and exit
 */

#include "common/log/DummyLogger.hpp"
#include "common/log/LogContext.hpp"
#include "common/utils/utils.hpp"
#include "objectstore/BackendFactory.hpp"
#include "objectstore/BackendVFS.hpp"
#include "objectstore/GenericObject.hpp"

#include <common/exception/NoSuchObject.hpp>
#include <getopt.h>
#include <iostream>
#include <nlohmann/json.hpp>
#include <stdexcept>

void print_help(const std::string& cmd) {
  std::cout << "Usage:" << cmd << " [--json] [--bodydump] [objectstoreURL] objectname" << std::endl;
}

int main(int argc, char** argv) {
  static struct option longopts[] = {
    {"help",     no_argument, nullptr, 'h'},
    {"json",     no_argument, nullptr, 'j'},
    {"bodydump", no_argument, nullptr, 'b'},
    {nullptr,    0,           nullptr, 0  }
  };

  bool full_json = false;
  bool dump_object_body_only = false;

  // Prevent getopt() from printing an error message if it does not recognize
  // an option character
  opterr = 0;

  for (int opt = 0; (opt = getopt_long(argc, argv, "", longopts, nullptr)) != -1;) {
    switch (opt) {
      case 'h':
        print_help(argv[0]);
        return 0;
      case 'j':
        full_json = true;
        break;
      case 'b':
        dump_object_body_only = true;
        break;
      case '?':
      default: {
        print_help(argv[0]);
        std::cerr << "Unknown command-line option" << std::endl;
        ::exit(EXIT_FAILURE);
      }
    }
  }

  const int nbArgs = argc - optind;

  if (nbArgs != 1 && nbArgs != 2) {
    print_help(argv[0]);
    std::cerr << "Wrong number of positional arguments: expected 1 or 2: [objectstoreURL] objectname" << std::endl;
    ::exit(EXIT_FAILURE);
  }

  try {
    cta::log::DummyLogger dl("", "");
    std::unique_ptr<cta::objectstore::Backend> be;
    std::string objectName;
    if (2 == nbArgs) {
      be.reset(cta::objectstore::BackendFactory::createBackend(argv[optind], dl).release());
      objectName = argv[optind + 1];
    } else {
      be = std::move(cta::objectstore::BackendFactory::createBackend(
        cta::utils::readSingleLineConfigFile("/etc/cta/cta-scheduler.conf"),
        dl));
      objectName = argv[optind];
    }
    // If the backend is a VFS, make sure we don't delete it on exit.
    // If not, nevermind.
    try {
      dynamic_cast<cta::objectstore::BackendVFS&>(*be).noDeleteOnExit();
    } catch (std::bad_cast&) {}
    cta::objectstore::GenericObject ge(objectName, *be);
    ge.fetchNoLock();
    auto params = be->getParams();
    std::string objectStorePath = params->toURL();
    auto [headerDump, bodyDump] = ge.dump();
    using Json = nlohmann::ordered_json;
    if (dump_object_body_only) {
      std::cout << Json::parse(bodyDump).dump(2) << std::endl;
    } else if (full_json) {
      const Json result = {
        {"objectStorePath", objectStorePath        },
        {"objectName",      objectName             },
        {"headerDump",      Json::parse(headerDump)},
        {"bodyDump",        Json::parse(bodyDump)  }
      };
      std::cout << result.dump(2) << std::endl;
    } else {
      std::cout << "Object store path: " << objectStorePath << std::endl;
      std::cout << "Object name: " << objectName << std::endl;
      std::cout << "Header dump:" << std::endl;
      std::cout << headerDump;
      std::cout << "Body dump:" << std::endl;
      std::cout << bodyDump;
      std::cout << std::endl;
    }
  } catch (cta::exception::NoSuchObject&) {
    std::cerr << "Object not found in the object store" << std::endl;
    ::exit(EXIT_FAILURE);
  } catch (std::exception& e) {
    std::cerr << "Failed to dump object: " << std::endl << e.what() << std::endl;
    ::exit(EXIT_FAILURE);
  }

  ::exit(EXIT_SUCCESS);
}
