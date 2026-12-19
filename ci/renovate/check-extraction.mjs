// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

// Catch changes that silently stop Renovate from finding dependencies.
// Check its dry-run output for at least one dependency per file matched by the
// custom managers and for every digest-pinned IMAGE_ variable in .gitlab-ci.yml.

import { globSync, readFileSync } from 'node:fs';
import { createInterface } from 'node:readline';

const { customManagers } = JSON.parse(readFileSync('renovate.json', 'utf8'));
const extracted = new Map();

// Renovate emits the extracted package files as one JSON log record in dry-run mode.
for await (const line of createInterface({ input: process.stdin })) {
  const { packageFiles } = JSON.parse(line);
  for (const { packageFile, deps } of packageFiles?.regex ?? []) {
    extracted.set(packageFile, deps);
  }
}

function reportMissing(target) {
  console.error(`Renovate missed ${target}. Check the source format and custom managers in renovate.json.`);
  process.exitCode = 1;
}

for (const { managerFilePatterns } of customManagers) {
  for (const pattern of managerFilePatterns) {
    const files = globSync(pattern);
    if (!files.length) reportMissing(pattern);
    for (const file of files) {
      if (!extracted.get(file)?.length) reportMissing(file);
    }
  }
}

// A single missing image can go unnoticed when the other CI images still match.
const images = extracted.get('.gitlab-ci.yml') ?? [];
for (const line of readFileSync('.gitlab-ci.yml', 'utf8').split('\n')) {
  const variable = line.trim().split(':')[0];
  if (variable.startsWith('IMAGE_') && line.includes('@sha256:') &&
      !images.some(dep => line.includes(dep.replaceString))) {
    reportMissing(`.gitlab-ci.yml variable ${variable}`);
  }
}
