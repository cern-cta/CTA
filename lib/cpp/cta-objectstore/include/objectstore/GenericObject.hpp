/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "objectstore/ObjectOps.hpp"

#include "objectstore/cta.pb.h"

namespace cta::objectstore {

class GenericObject : public ObjectOps<serializers::GenericObject, serializers::GenericObject_t> {
public:
  GenericObject(const std::string& name, Backend& os)
      : ObjectOps<serializers::GenericObject, serializers::GenericObject_t>(os, name) {};

  CTA_GENERATE_EXCEPTION_CLASS(ForbiddenOperation);

  /** This object has a special, relaxed version of header parsing as all types
   * of objects are accepted here. */
  void getHeaderFromObjectData(const std::string& objData) override;

  /** Overload of ObjectOps's implementation: this special object does not really
   parse its payload */
  void getPayloadFromHeader() override {}

  /** Overload of ObjectOps's implementation: we will leave the payload transparently
   * untouched and only deal with header parameters */
  void commit() override;

  /** Get the object's type (type is forced implicitly in other classes) */
  serializers::ObjectType type() const;

  /** Overload of ObjectOps's implementation: this operation is forbidden. Generic
   * Object is only used to manipulate existing objects */
  void insert() override;

  /** Overload of ObjectOps's implementation: this operation is forbidden. Generic
   * Object is only used to manipulate existing objects */
  void initialize() override;

  /** Overload of ObjectOps's implementation: this operation is forbidden. Generic
   * Object cannot be garbage collected as-is */
  void garbageCollect(const std::string& presumedOwner,
                      AgentReference& agentReference,
                      log::LogContext& lc,
                      cta::catalogue::Catalogue& catalogue) override;

  /** This dispatcher function will call the object's garbage collection function.
   * It also handles the passed lock and returns is unlocked.
   * The object is expected to be passed exclusive locked and already fetched.
   * No extra care will be required from the object
   *
   * @param lock reference to the generic object's lock
   * @param presumedOwner address of the agent which pointed to the object
   * @param agent reference object allowing creation of new objects when needed (at least for requeuing of requests)
   * @params lc log context passed to garbage collection routines to log GC steps.
   * @params catalogue reference to the catalogue, used by some garbage collection routines (specially for RetrieveRequests
   * which are tape status dependent.
   */
  void garbageCollectDispatcher(ScopedExclusiveLock& lock,
                                const std::string& presumedOwner,
                                AgentReference& agentReference,
                                log::LogContext& lc,
                                cta::catalogue::Catalogue& catalogue);

  /** This dispatcher function will call the object's dump.
   * It also handles the passed lock.
   *
   * @param lock reference to the generic object's lock
   */
  std::pair<std::string, std::string> dump();

  CTA_GENERATE_EXCEPTION_CLASS(UnsupportedType);

  /**
   * This method will extract contents of the generic object's header and
   * transfer them to the header of the destination
   * The source (this) will be emptied.
   * @param destination pointed to the new object's destination
   */
  void transplantHeader(ObjectOpsBase& destination) const;

  /**
   * This method exposes the reference to the object store.
   */
  Backend& objectStore();
};

}  // namespace cta::objectstore
