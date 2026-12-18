/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "rpc/auth/kerberos/ServerNegotiationRequestHandler.hpp"

#include "common/exception/Exception.hpp"
#include "common/log/LogContext.hpp"
#include "common/utils/utils.hpp"
#include "rpc/auth/kerberos/NegotiationService.hpp"

cta::admin_api::rpc::kerberos::NegotiationRequestHandler::NegotiationRequestHandler(
  cta::log::Logger& log,
  NegotiationService& negotiationService,
  cta::xrd::Negotiation::AsyncService& ctaNegotiationSvc,
  const std::string& strKeytab,
  const std::string& strService)
    : m_log(log),
      m_tag(this),
      m_negotiationService(negotiationService),
      m_ctaNegotiationSvc(ctaNegotiationSvc),
      m_strKeytab(strKeytab),
      m_strService(strService),
      m_rwNegotiation(&m_ctx) {}

cta::admin_api::rpc::kerberos::NegotiationRequestHandler::~NegotiationRequestHandler() {
  OM_uint32 gssMajStat, gssMinStat;

  gssMajStat = gss_release_cred(&gssMinStat, &m_serverCreds);
  if (gssMajStat != GSS_S_COMPLETE) {
    logGSSErrors(
      "In grpc::server::NegotiationRequestHandler::~NegotiationRequestHandler(): gss_release_cred() major status.",
      gssMajStat,
      GSS_C_GSS_CODE);
    logGSSErrors(
      "IN grpc::server::NegotiationRequestHandler::~NegotiationRequestHandler(): gss_release_cred() minor status",
      gssMinStat,
      GSS_C_MECH_CODE);
  }
}

void cta::admin_api::rpc::kerberos::NegotiationRequestHandler::init() {
  gss_OID mech = GSS_C_NO_OID;
  registerKeytab(m_strKeytab);
  acquireCreds(m_strService, mech, &m_serverCreds);
}

void cta::admin_api::rpc::kerberos::NegotiationRequestHandler::logGSSErrors(const std::string& strContext,
                                                                            uint32_t gssCode,
                                                                            int iType) {
  log::LogContext lc(m_log);
  log::ScopedParamContainer params(lc);
  uint32_t displayCallMinStatus;
  uint32_t displayCallStatus;
  gss_buffer_desc gssMsg;
  uint32_t gssMsgCtx = 0;
  uint32_t idx = 0;

  params.add("tag", m_tag);
  params.add("gssCode", std::to_string(gssCode));

  /*
   * Because gss_display_status() only displays one status code at a time,
   * and some functions can return multiple status conditions,
   * it should be invoked as part of a loop.
   */
  do {
    displayCallStatus = gss_display_status(&displayCallMinStatus, gssCode, iType, GSS_C_NULL_OID, &gssMsgCtx, &gssMsg);
    if (GSS_ERROR(displayCallStatus)) {
      // gss_display_status errored
      params.add("gssMsgCtx_" + std::to_string(idx), std::to_string(gssMsgCtx));
      params.add("gssDisplayCallStatus_" + std::to_string(idx), std::to_string(displayCallStatus));
      params.add("gssDisplayCallMinStatus_" + std::to_string(idx), std::to_string(displayCallMinStatus));
      break;
    }

    params.add("gssMsgStr_" + std::to_string(idx), std::string((char*) gssMsg.value, gssMsg.length));
    gss_release_buffer(&displayCallMinStatus, &gssMsg);

    ++idx;

  } while (gssMsgCtx);

  lc.log(cta::log::ERROR, strContext);
}

void cta::admin_api::rpc::kerberos::NegotiationRequestHandler::registerKeytab(const std::string& strKeytab) {
  OM_uint32 gssMajStat;

  gssMajStat = krb5_gss_register_acceptor_identity(m_strKeytab.c_str());
  if (gssMajStat != GSS_S_COMPLETE) {
    logGSSErrors("In grpc::server::NegotiationRequestHandler::registerKeytab(): krb5_gss_register_acceptor_identity() "
                 "major status.",
                 gssMajStat,
                 GSS_C_GSS_CODE);
    throw cta::exception::Exception(
      "In grpc::server::NegotiationRequestHandler::registerKeytab(): Failed to register keytab: " + strKeytab);
  }
}

void cta::admin_api::rpc::kerberos::NegotiationRequestHandler::releaseName(const std::string& strContext,
                                                                           gss_name_t* pGssName) {
  OM_uint32 gssMajStat, gssMinStat;

  gssMajStat = gss_release_name(&gssMinStat, pGssName);
  if (gssMajStat != GSS_S_COMPLETE) {
    logGSSErrors(strContext + " gss_release_name() major status.", gssMajStat, GSS_C_GSS_CODE);
    logGSSErrors(strContext + " gss_release_name() minor status.", gssMinStat, GSS_C_MECH_CODE);
  }
}

void cta::admin_api::rpc::kerberos::NegotiationRequestHandler::acquireCreds(const std::string& strService,
                                                                            gss_OID gssMech,
                                                                            gss_cred_id_t* pGssServerCreds) {
  gss_buffer_desc gssNameBuf = GSS_C_EMPTY_BUFFER;
  gss_name_t gssServerName = GSS_C_NO_NAME;
  OM_uint32 gssMajStat, gssMinStat;
  gss_OID_set_desc gssMechlist;
  gss_OID_set gssMechs = GSS_C_NO_OID_SET;

  // gss_buffer_desc is not const correct by the looks of it, so instead of casting away the const
  // we just copy the string
  std::string strServiceBuf = strService;
  gssNameBuf.value = strServiceBuf.data();
  gssNameBuf.length = strService.size();

// Prefer to import as a krb5 principal if available
// GSS_KRB5_NT_PRINCIPAL_NAME is defined in gssapi_krb5.h on many installs.
// If it's not available at compile time, fall back to hostbased service only if necessary.
#if defined(GSS_KRB5_NT_PRINCIPAL_NAME)
  gssMajStat = gss_import_name(&gssMinStat, &gssNameBuf, (gss_OID) GSS_KRB5_NT_PRINCIPAL_NAME, &gssServerName);
#else
  // Fallback: try exact user-style name first (GSS_C_NT_USER_NAME)
  gssMajStat = gss_import_name(&gssMinStat, &gssNameBuf, (gss_OID) GSS_C_NT_USER_NAME, &gssServerName);
  if (gssMajStat != GSS_S_COMPLETE) {
    // If user name import fails, try hostbased service (old behavior)
    gssMajStat = gss_import_name(&gssMinStat, &gssNameBuf, (gss_OID) gss_nt_service_name, &gssServerName);
  }
#endif

  if (gssMajStat != GSS_S_COMPLETE) {
    logGSSErrors("In grpc::server::NegotiationRequestHandler::acquireCreds(): gss_import_name() major status.",
                 gssMajStat,
                 GSS_C_GSS_CODE);
    logGSSErrors("In grpc::server::NegotiationRequestHandler::acquireCreds(): gss_import_name() minor status.",
                 gssMinStat,
                 GSS_C_MECH_CODE);
    throw cta::exception::Exception(
      "In grpc::server::NegotiationRequestHandler::acquireCreds(): Failed to import service principal: " + strService);
  }

  if (gssMech != GSS_C_NO_OID) {
    gssMechlist.count = 1;
    gssMechlist.elements = gssMech;
    gssMechs = &gssMechlist;
  }
  gssMajStat =
    gss_acquire_cred(&gssMinStat, gssServerName, 0, gssMechs, GSS_C_ACCEPT, pGssServerCreds, nullptr, nullptr);

  releaseName("In grpc::server::NegotiationRequestHandler::acquireCreds():", &gssServerName);

  if (gssMajStat != GSS_S_COMPLETE) {
    logGSSErrors("In grpc::server::NegotiationRequestHandler::acquireCreds(): gss_acquire_cred() major status.",
                 gssMajStat,
                 GSS_C_GSS_CODE);
    logGSSErrors("In grpc::server::NegotiationRequestHandler::acquireCreds(): gss_acquire_cred() minor status.",
                 gssMinStat,
                 GSS_C_MECH_CODE);
    throw cta::exception::Exception(
      "In grpc::server::NegotiationRequestHandler::acquireCreds(): Failed to get Kerberos credentials.");
  }
}

bool cta::admin_api::rpc::kerberos::NegotiationRequestHandler::next(const bool bOk) {
  bool bNext = false;
  log::LogContext lc(m_log);

  // Check the state and report an error
  if (!bOk) {
    switch (m_streamState) {
      case StreamState::PROCESSING: {
        log::ScopedParamContainer params(lc);
        params.add("tag", m_tag);
        lc.log(cta::log::INFO,
               "In grpc::server::NegotiationRequestHandler::next(): Server has been shut down before receiving a "
               "matching request.");
      } break;
      default: {
        log::ScopedParamContainer params(lc);
        params.add("tag", m_tag);
        lc.log(cta::log::DEBUG,
               "In grpc::server::NegotiationRequestHandler::next(): Request processing aborted: call is cancelled or "
               "connection is dropped.");
      } break;
    }
    return bNext;
  }
  // else everything is OK
  bNext = true;

  switch (m_streamState) {
    case StreamState::NEW:
      m_ctaNegotiationSvc.RequestNegotiate(&m_ctx,
                                           &m_rwNegotiation,
                                           &m_negotiationService.completionQueue(),
                                           &m_negotiationService.completionQueue(),
                                           m_tag);
      m_streamState = StreamState::ADVERTISE_SPN;
      break;
    case StreamState::ADVERTISE_SPN:
      m_negotiationService.registerHandler().next(bOk);
      m_response.set_service_principal_name(m_strService);
      m_rwNegotiation.Write(m_response, m_tag);  // advertise SPN to client
      m_streamState = StreamState::PROCESSING;
      m_response.set_service_principal_name("");
      break;
    case StreamState::PROCESSING:
      m_rwNegotiation.Read(&m_request, m_tag);  // read first m_request
      m_streamState = StreamState::WRITE;
      break;
    case StreamState::READ:
      m_rwNegotiation.Read(&m_request, m_tag);
      m_streamState = StreamState::WRITE;
      break;
    case StreamState::WRITE: {
      // Accept sec context
      gss_buffer_desc gssRecvToken {0, GSS_C_NO_BUFFER};  // length, value
      gss_buffer_desc gssSendToken {0, GSS_C_NO_BUFFER};
      gss_name_t gssSrcName = GSS_C_NO_NAME;
      gss_OID gssOidMechType;
      OM_uint32 gssMajStat;
      OM_uint32 gssAccSecMinStat;
      OM_uint32 gssMinStat;
      OM_uint32 gssRetFlags;

      const uint8_t* pChallengeData = reinterpret_cast<const uint8_t*>(m_request.challenge().c_str());
      gssRecvToken.length = m_request.challenge().size();
      gssRecvToken.value = const_cast<void*>(reinterpret_cast<const void*>(pChallengeData));

      gssMajStat = gss_accept_sec_context(&gssAccSecMinStat,
                                          &m_gssCtx,
                                          m_serverCreds,
                                          &gssRecvToken,
                                          GSS_C_NO_CHANNEL_BINDINGS,
                                          &gssSrcName,
                                          &gssOidMechType,
                                          &gssSendToken,
                                          &gssRetFlags,
                                          nullptr,  /* time_rec */
                                          nullptr); /* del_cred_handle */

      switch (gssMajStat) {
        // https://www.ietf.org/archive/id/draft-perez-krb-wg-gss-preauth-03.html
        case GSS_S_CONTINUE_NEEDED:
          m_response.set_is_complete(false);
          m_response.set_challenge(std::string(reinterpret_cast<const char*>(gssSendToken.value), gssSendToken.length));
          m_response.set_token("");
          gss_release_buffer(&gssMinStat, &gssSendToken);
          m_rwNegotiation.Write(m_response, m_tag);
          m_streamState = StreamState::READ;
          break;
        case GSS_S_COMPLETE: {
          m_streamState = StreamState::FINISH;
          m_response.set_is_complete(true);
          m_response.set_challenge(std::string(reinterpret_cast<const char*>(gssSendToken.value), gssSendToken.length));
          /*
             * The token can be of any type
             * in the past, KRB token was used
             * now we pass a nonce to the client instead for extra security
             */
          auto nonce = cta::utils::generate256BitHex();
          m_response.set_token(nonce);

          // Extract the local username (without realm) from the GSS context
          gss_buffer_desc gssLocalNameBuf = GSS_C_EMPTY_BUFFER;
          OM_uint32 gssLocalNameMajStat, gssLocalNameMinStat;
          gssLocalNameMajStat = gss_localname(&gssLocalNameMinStat, gssSrcName, GSS_C_NO_OID, &gssLocalNameBuf);

          std::string clientPrincipal;
          if (gssLocalNameMajStat == GSS_S_COMPLETE) {
            clientPrincipal = std::string(reinterpret_cast<const char*>(gssLocalNameBuf.value), gssLocalNameBuf.length);
            gss_release_buffer(&gssMinStat, &gssLocalNameBuf);
          } else {
            logGSSErrors("In grpc::server::NegotiationRequestHandler::next(): gss_localname() major status.",
                         gssLocalNameMajStat,
                         GSS_C_GSS_CODE);
            logGSSErrors("In grpc::server::NegotiationRequestHandler::next(): gss_localname() minor status.",
                         gssLocalNameMinStat,
                         GSS_C_MECH_CODE);
            m_streamState = StreamState::ERROR;
            m_response.set_is_complete(false);
            m_response.set_token("");
            m_response.set_error_msg(
              "Negotiation request failed: could not extract the local username from the GSS context");
            gss_release_buffer(&gssMinStat, &gssSendToken);
            m_rwNegotiation.Write(m_response, m_tag);
            break;
          }

          // Store token with both client principal (username) and service principal
          m_negotiationService.krbTokenStore().store(nonce,
                                                     clientPrincipal);  // Client principal (authenticated user)

          m_rwNegotiation.Write(m_response, m_tag);
          break;
        }
        case GSS_S_DEFECTIVE_TOKEN:
        case GSS_S_DEFECTIVE_CREDENTIAL:
        case GSS_S_NO_CRED:
        case GSS_S_CREDENTIALS_EXPIRED:
        case GSS_S_BAD_BINDINGS:
        case GSS_S_NO_CONTEXT:
        case GSS_S_BAD_SIG:
        case GSS_S_OLD_TOKEN:
        case GSS_S_DUPLICATE_TOKEN:
        case GSS_S_BAD_MECH:
        case GSS_S_FAILURE:
          m_streamState = StreamState::ERROR;
          logGSSErrors("In grpc::server::NegotiationRequestHandler::next(): gss_accept_sec_context() major status.",
                       gssMajStat,
                       GSS_C_GSS_CODE);
          logGSSErrors("In grpc::server::NegotiationRequestHandler::next(): gss_accept_sec_context() minor status.",
                       gssAccSecMinStat,
                       GSS_C_MECH_CODE);
          m_response.set_is_complete(false);
          m_response.set_challenge("");
          m_response.set_token("");
          m_response.set_error_msg("Negotiation request failed");
          gss_release_buffer(&gssMinStat, &gssSendToken);
          m_rwNegotiation.Write(m_response, m_tag);
          break;
        default:
          // No default
          break;
      }

      releaseName("In grpc::server::NegotiationRequestHandler::next():", &gssSrcName);
    }

    break;
    case StreamState::ERROR:
      m_streamState = StreamState::FINISH;
      m_rwNegotiation.Finish(::grpc::Status::CANCELLED, m_tag);
      break;
    case StreamState::FINISH:
      if (m_gssCtx != GSS_C_NO_CONTEXT) {
        OM_uint32 gssMinStat;
        gss_delete_sec_context(&gssMinStat, &m_gssCtx, GSS_C_NO_BUFFER);
        if (gssMinStat != GSS_S_COMPLETE) {
          logGSSErrors("In grpc::server::NegotiationRequestHandler::next(): gss_delete_sec_context() minor status",
                       gssMinStat,
                       GSS_C_MECH_CODE);
        }
      }
      bNext = false;
      break;
    default:
      // no default
      break;
  }

  return bNext;
}
