#!/bin/bash

# SPDX-FileCopyrightText: 2022 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Generate the C++ schema map from the catalogue source directory and schema submodule.
die() {
  echo "$@" 1>&2
  exit 1
}

databaseTypes=('oracle' 'sqlite' 'postgres')
schemaPostfix='_catalogue_schema.sql'
cd "$2" || exit
buffFile="./temp"
tempFilePath="$1/TMPAllCatalogueSchema.hpp"
finalFilePath="$1/AllCatalogueSchema.hpp"

trap 'rm -f "$buffFile"' EXIT

mapSchemaCode='
{
'
for schemaVersionDir in */; do
  schemaVersion=${schemaVersionDir%/}
  [[ "$schemaVersion" =~ ^[0-9]+[.][0-9]+$ ]] || continue
  mapSchemaCode+="  {\"$schemaVersion\",
    {
    "
  for databaseType in "${databaseTypes[@]}"; do
    schemaSqlFilePath="$schemaVersion/$databaseType$schemaPostfix"
    [[ -r "$schemaSqlFilePath" ]] || die "Unable to open file $schemaSqlFilePath"
    schemaSql=$(cat "$schemaSqlFilePath" | sed 's/^/\ \ \"/' | sed 's/$/\"/')
    mapSchemaCode+="  {\"$databaseType\",$schemaSql
      },
"
  done
  mapSchemaCode+="    }"
  mapSchemaCode+="  },
"
done
mapSchemaCode+="};"
echo "$mapSchemaCode" > $buffFile
sed "/ALL_SCHEMA_MAP/r $buffFile" "$1/AllCatalogueSchema.hpp.in" > $tempFilePath || die "Unable to create the map containing all catalogue schemas"

# Compare the temporary output file with the existing output file to avoid regenerating it if it hasn't changed
if ! cmp -s $tempFilePath $finalFilePath; then
  mv $tempFilePath $finalFilePath
else
  rm $tempFilePath
fi

exit 0
