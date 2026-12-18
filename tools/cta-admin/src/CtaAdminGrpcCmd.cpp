/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
*/

#include "CtaAdminGrpcCmd.hpp"

#include "AsyncClient.hpp"
#include "ClientNegotiationRequestHandler.hpp"
#include "CtaAdminTextFormatter.hpp"
#include "callback_api/CtaAdminClientReadReactor.hpp"
#include "common/exception/UserError.hpp"
#include "common/log/FileLogger.hpp"
#include "common/log/LogContext.hpp"
#include "common/log/Logger.hpp"
#include "common/utils/Base64.hpp"
#include "common/utils/utils.hpp"
#include "config/Config.hpp"
#include "utils.hpp"

#include <cstdlib>  // for getenv
#include <iostream>
#include <string>
#include <unistd.h>

namespace cta::admin {

void CtaAdminGrpcCmd::setupJwtAuthenticatedAdminCall(grpc::ClientContext& context, const std::string& token) const {
  context.AddMetadata("authorization", "Bearer " + token);
}

void CtaAdminGrpcCmd::setupKrb5AuthenticatedAdminCall(std::shared_ptr<grpc::Channel> spChannelNegotiation,
                                                      grpc::ClientContext& context,
                                                      cta::log::FileLogger& log) const {
  // First do a negotiation call to obtain a kerberos token, which will be attached to the call metadata
  // Storage for the KRB token
  std::string strToken {""};
  // Encoded token to be send as part of metadata
  std::string strEncodedToken {""};
  cta::frontend::grpc::client::AsyncClient<cta::xrd::Negotiation> clientNeg(log, spChannelNegotiation);
  try {
    strToken = clientNeg.exe<cta::frontend::grpc::client::NegotiationRequestHandler>()->token();
    /*
     * TODO: ???
     *        Move encoder to client::NegotiationRequestHandler
     *        or server::NegotiationRequestHandler
     *        or KerberosAuthenticator
     *       ???
     */
    strEncodedToken = cta::utils::base64encode(strToken);

  } catch (const cta::exception::Exception& e) {
    /*
     * In case of any problems with the negotiation service,
     * log and stop the execution
     */
    cta::log::LogContext lc(log);
    lc.log(cta::log::CRIT,
           "In cta::frontend::grpc::client::CtaAdminGrpcCmdDeprecated::exe(): Problem with the negotiation service.");
    throw;  // rethrow
  }

  // Attach the Kerberos token directly to the ClientContext as per-call metadata
  // This is similar to how JWT authentication works, but uses a different metadata key
  context.AddMetadata("authorization", "Negotiate " + strEncodedToken);
}

// Implement the send() method here, by wrapping the Admin rpc call
void CtaAdminGrpcCmd::send(const CtaAdminParsedCmd& parsedCmd, const std::string& configFile) const {
  Config config(configFile);
  const auto& request = parsedCmd.getRequest();
  // Validate the Protocol Buffer
  try {
    validateCmd(request.admincmd());
  } catch (std::runtime_error& ex) {
    parsedCmd.throwUsage(ex.what());
  }

  // now construct the Admin call
  grpc::ClientContext context;
  grpc::Status status;
  std::shared_ptr<grpc::ChannelCredentials> credentials;
  grpc::SslCredentialsOptions sslOptions;

  auto endpoint = config.getOptionValueStr("cta.endpoint");
  if (!endpoint.has_value()) {
    std::cout << "Configuration error: cta.endpoint missing from " + configFile << std::endl;
    throw std::runtime_error("Configuration error: cta.endpoint missing from " + configFile);
  }

  if (auto caCert = config.getOptionValueStr("grpc.tls.chain_cert_path"); caCert) {
    std::string caCertContents = cta::utils::readFileAsString(caCert.value());
    sslOptions.pem_root_certs = caCertContents;
  } else {
    sslOptions.pem_root_certs = "";
  }
  credentials = grpc::SslCredentials(sslOptions);

  // gRPC stream server
  const std::string GRPC_SERVER = endpoint.value();
  // Service name
  // Create a channel to the KRB-GSI negotiation service
  std::shared_ptr<::grpc::Channel> spChannel {::grpc::CreateChannel(GRPC_SERVER, credentials)};
  cta::log::FileLogger log(GRPC_SERVER, "cta-admin", "/var/log/cta-admin.log", cta::log::INFO);
  cta::log::LogContext lc(log);

  // Determine authentication method: env variable overrides config, default to krb5
  std::string authMethod;
  if (std::string authMethodEnv = cta::utils::getEnv("CTA_ADMIN_GRPC_AUTH_METHOD"); !authMethodEnv.empty()) {
    // Environment variable takes precedence
    authMethod = authMethodEnv;
  } else {
    // Check config file, default to krb5 if not specified
    authMethod = config.getOptionValueStr("grpc.cta_admin_auth_method").value_or("");
    if (authMethod.empty()) {
      lc.log(cta::log::DEBUG,
             "Authentication method not specified either in config or through environment variable "
             "CTA_ADMIN_GRPC_AUTH_METHOD, using Kerberos to authenticate!");
      authMethod = "krb5";
    }
  }

  // Validate and process the authentication method
  if (authMethod == "jwt") {
    // Resolve JWT token content:
    // 1. `CTA_JWT_TOKEN` env var
    // 2. `grpc.jwt_token_path` config option
    std::string token;

    if (std::string jwtTokenEnv = cta::utils::getEnv("CTA_JWT_TOKEN"); !jwtTokenEnv.empty()) {
      // get rid of possible newlines at the end
      token = cta::utils::trimString(jwtTokenEnv);
    } else {
      std::string tokenPath = config.getOptionValueStr("grpc.jwt_token_path").value_or("");
      if (tokenPath.empty()) {
        throw cta::exception::UserError("JWT authentication specified but no token provided. "
                                        "Set CTA_JWT_TOKEN or configure grpc.jwt_token_path");
      }
      token = cta::utils::readSingleLineConfigFile(tokenPath);
    }

    // check format of JWT, raise exception if not valid
    if (!cta::frontend::grpc::utils::isJwtFormatValid(token)) {
      throw cta::exception::UserError("JWT is not well-formed");
    }

    setupJwtAuthenticatedAdminCall(context, token);
  } else if (authMethod == "krb5") {
    setupKrb5AuthenticatedAdminCall(spChannel, context, log);
  } else {
    throw cta::exception::UserError("Unrecognized authentication method '" + authMethod + "' specified");
  }

  if (!isStreamCmd(request.admincmd())) {
    cta::xrd::Response response;

    // need method to obtain credentials - configuration will tell me which credentials to use
    std::unique_ptr<cta::xrd::CtaRpc::Stub> client_stub = cta::xrd::CtaRpc::NewStub(spChannel);

    // do all the filling in of the command to send
    status = client_stub->Admin(&context, request, &response);

    if (!status.ok()) {
      switch (status.error_code()) {
        case ::grpc::StatusCode::INVALID_ARGUMENT:
          throw cta::exception::UserError(status.error_message());
        case ::grpc::StatusCode::FAILED_PRECONDITION:
          throw cta::exception::Exception(status.error_message());
        case ::grpc::StatusCode::UNKNOWN:
        default:
          throw std::runtime_error(status.error_message());
      }
    }
    if (!response.message_txt().empty()) {
      std::cout << response.message_txt();
    }
  } else {
    // insecure channel credentials won't work anymore, need TLS
    std::unique_ptr<cta::xrd::CtaRpcStream::Stub> client_stub = cta::xrd::CtaRpcStream::NewStub(spChannel);
    // Also create a ClientReadReactor instance to handle the command. Declared here rather than
    // inside the try block below, so that it is still in scope for throwIfError() afterwards.
    std::unique_ptr<CtaAdminClientReadReactor> client_reactor;
    try {
      client_reactor = std::make_unique<CtaAdminClientReadReactor>(context, client_stub.get(), parsedCmd);
      status = client_reactor->Await();
      // close the json delimiter, open is done inside command execution
      if (CtaAdminParsedCmd::isJson()) {
        std::cout << CtaAdminParsedCmd::jsonCloseDelim();
      }
    } catch (std::exception& ex) {
      throw std::runtime_error(std::string("An exception was thrown in CtaAdminClientReactor: ") + ex.what());
    }
    // An RSP_ERR_* response is reported the same way as the status check below: a command the
    // frontend rejected must not exit with a success code, and the exceptions thrown here are meant
    // for main() to report with their original type intact, so this must happen outside the try
    // block above rather than be re-wrapped by its catch.
    client_reactor->throwIfError();
    // The status is reported the same way as for the non streaming commands above: a command the
    // frontend rejected must not exit with a success code, and the message belongs on stderr so
    // that it does not end up in the output of a --json command. This is done outside of the try
    // block above, as the exceptions thrown here are meant for main() to report.
    if (!status.ok()) {
      switch (status.error_code()) {
        case ::grpc::StatusCode::INVALID_ARGUMENT:
          throw cta::exception::UserError(status.error_message());
        case ::grpc::StatusCode::FAILED_PRECONDITION:
          throw cta::exception::Exception(status.error_message());
        case ::grpc::StatusCode::UNKNOWN:
        default:
          throw std::runtime_error(status.error_message());
      }
    }
  }
}

}  // namespace cta::admin

/*!
* Start here
*
* @param    argc[in]    The number of command-line arguments
* @param    argv[in]    The command-line arguments
*/

static bool useColor() {
  if (std::getenv("NO_COLOR")) {
    return false;
  }
  if (const std::string term = cta::utils::getEnv("TERM"); term.empty() || term == "dumb") {
    return false;
  }
  return isatty(STDERR_FILENO);
}

int main(int argc, const char** argv) {
  using namespace cta::admin;

  if (std::string hideDeprecated = cta::utils::getEnv("CTA_ADMIN_HIDE_DEPRECATED");
      hideDeprecated.empty() || (hideDeprecated != "true" && hideDeprecated != "1")) {
    const std::vector<std::string> lines = {
      "╭─────────────────────────────── DEPRECATED ──────────────────────────────╮",
      "│  cta-admin is deprecated and will be discontinued in a future release.  │",
      "│                                                                         │",
      "│  Please use cta-cli (`cta`) instead.                                    │",
      "│                                                                         │",
      "│  Visit https://cta.docs.cern.ch/latest/ops/tools/cta-admin/ for more    │",
      "│  information.                                                           │",
      "╰─────────────────────────────────────────────────────────────────────────╯",
      "",
    };
    const bool color = useColor();
    std::string on = color ? "\o{033}[33;100m" : "";
    std::string off = color ? "\o{033}[0m" : "";
    for (const auto& line : lines) {
      std::cerr << on << line << off << '\n';
    }
  }

  try {
    // Parse the command line arguments
    CtaAdminParsedCmd parsedCmd(argc, argv);
    // get the grpc endpoint from the config? but for now, use
    std::string configFile = parsedCmd.getConfigFilePath();

    CtaAdminGrpcCmd cmd;
    // Send the protocol buffer
    cmd.send(parsedCmd, configFile);

    // Delete all global objects allocated by libprotobuf
    google::protobuf::ShutdownProtobufLibrary();

    return 0;
  } catch (cta::exception::UserError& ex) {
    std::cerr << ex.getMessageValue() << std::endl;
    return 2;
  } catch (cta::exception::Exception& ex) {
    std::cerr << ex.getMessageValue() << std::endl;
  } catch (std::runtime_error& ex) {
    std::cerr << ex.what() << std::endl;
  } catch (std::exception& ex) {
    std::cerr << "Caught exception: " << ex.what() << std::endl;
  } catch (...) {
    std::cerr << "Caught an unknown exception" << std::endl;
  }

  return 1;
}
