/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "objectstore/ProtocolBuffersAlgorithms.hpp"

void cta::objectstore::serializers::removeString(::google::protobuf::RepeatedPtrField<::std::string>* field,
                                                 const std::string& value) {
  removeOccurences(field, value);
}

size_t cta::objectstore::serializers::findString(::google::protobuf::RepeatedPtrField<::std::string>* field,
                                                 const std::string& value) {
  for (size_t i = 0; i < (size_t) field->size(); i++) {
    if (value == field->Get(i)) {
      return i;
    }
  }
  throw NotFound("In cta::objectstore::serializers::findString: string not found");
}

size_t cta::objectstore::serializers::findStringFrom(::google::protobuf::RepeatedPtrField<::std::string>* field,
                                                     size_t fromIndex,
                                                     const std::string& value) {
  for (size_t i = fromIndex; i < (size_t) field->size(); i++) {
    if (value == field->Get(i)) {
      return i;
    }
  }
  throw NotFound("In cta::objectstore::serializers::findString: string not found");
}
