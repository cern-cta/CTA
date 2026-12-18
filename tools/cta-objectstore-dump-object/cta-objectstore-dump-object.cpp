/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/exception/NoSuchObject.hpp"
#include "common/log/DummyLogger.hpp"
#include "common/utils/utils.hpp"
#include "objectstore/BackendFactory.hpp"
#include "objectstore/BackendVFS.hpp"
#include "objectstore/GenericObject.hpp"

#include <cstdlib>
#include <exception>
#include <getopt.h>
#include <iostream>
#include <nlohmann/json.hpp>
#include <string>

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
        return EXIT_FAILURE;
      }
    }
  }

  const int nbArgs = argc - optind;

  if (nbArgs != 1 && nbArgs != 2) {
    print_help(argv[0]);
    std::cerr << "Wrong number of positional arguments: expected 1 or 2: [objectstoreURL] objectname" << std::endl;
    return EXIT_FAILURE;
  }

  try {
    const std::string url =
      nbArgs == 2 ? argv[optind] : cta::utils::readSingleLineConfigFile("/etc/cta/cta-scheduler.conf");
    const std::string objectName = argv[argc - 1];
    cta::log::DummyLogger logger("", "");
    const auto backend = cta::objectstore::BackendFactory::createBackend(url, logger);
    if (auto* vfs = dynamic_cast<cta::objectstore::BackendVFS*>(backend.get())) {
      vfs->noDeleteOnExit();
    }

    cta::objectstore::GenericObject object(objectName, *backend);
    object.fetchNoLock();
    const auto objectStorePath = backend->getParams()->toURL();
    const auto [headerDump, bodyDump] = object.dump();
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
  } catch (const cta::exception::NoSuchObject&) {
    std::cerr << "Object not found in the object store" << std::endl;
    return EXIT_FAILURE;
  } catch (const std::exception& e) {
    std::cerr << "Failed to dump object: " << std::endl << e.what() << std::endl;
    return EXIT_FAILURE;
  }

  return EXIT_SUCCESS;
}
