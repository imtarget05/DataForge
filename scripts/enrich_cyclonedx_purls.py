"""Add canonical PyPI package URLs to a pip-audit CycloneDX JSON SBOM."""
from __future__ import annotations

import argparse
import json
import os
import re
import tempfile
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path

from packageurl import PackageURL
from packaging.licenses import InvalidLicenseExpression, canonicalize_license_expression


def _license_expression_from_text(text: str) -> str | None:
    """Recognize only standard license texts from an installed dist-info file."""
    if re.search(r'\b(?:bundled|bundle|vendored)\b', text, re.IGNORECASE):
        return None
    text = re.sub(r'(?m)^\s*#\s?', '', text).replace('#', ' ')
    normalized = re.sub(r'\s+', ' ', text).casefold()
    candidates = []
    mpl = normalized.find('mozilla public license version 2.0')
    if mpl >= 0:
        candidates.append((mpl, 'MPL-2.0'))
    psf = normalized.find('python software foundation license version 2')
    if psf >= 0:
        candidates.append((psf, 'PSF-2.0'))
    lgpl = normalized.find('gnu lesser general public license as published by the free software foundation')
    if (lgpl >= 0 and
            'either version 3 of the license, or (at your option) any later version' in
            normalized[lgpl:lgpl + 1200]):
        candidates.append((lgpl, 'LGPL-3.0-or-later'))
    apache = normalized.find('apache license')
    if apache >= 0 and 'version 2.0' in normalized[apache:apache + 300]:
        candidates.append((apache, 'Apache-2.0'))
    modified_bsd = normalized.find('modified bsd license')
    if (modified_bsd >= 0 and
            ('3-clause bsd' in normalized[modified_bsd:modified_bsd + 300] or
             'three-clause bsd' in normalized[modified_bsd:modified_bsd + 300])):
        candidates.append((modified_bsd, 'BSD-3-Clause'))
    mit = normalized.find('permission is hereby granted, free of charge, to any person obtaining a copy')
    if (mit >= 0 and
            'this permission notice shall be included in all copies or substantial portions' in normalized[mit:mit + 1800]):
        candidates.append((mit, 'MIT'))
    isc_signatures = (
        'permission to use, copy, modify, and/or distribute this software for any purpose with or without fee',
        'permission to use, copy, modify, and distribute this software for any purpose with or without fee',
    )
    isc_positions = [normalized.find(signature) for signature in isc_signatures]
    isc = min((position for position in isc_positions if position >= 0), default=-1)
    if isc >= 0 and 'this permission notice appear in all copies' in normalized[isc:isc + 1000]:
        candidates.append((isc, 'ISC'))
    bsd = normalized.find('redistribution and use in source and binary forms, with or without modification, are permitted')
    bsd_section = normalized[bsd:bsd + 1800] if bsd >= 0 else ''
    if (bsd >= 0 and 'neither the name of ' in bsd_section and
            'endorse or promote products derived from this software without specific prior written permission' in bsd_section):
        candidates.append((bsd, 'BSD-3-Clause'))
    elif (bsd >= 0 and '1. redistributions of source code must retain' in bsd_section and
          '2. redistributions in binary form must reproduce' in bsd_section and
          '3. ' not in bsd_section):
        candidates.append((bsd, 'BSD-2-Clause'))
    expressions = {expression for _position, expression in candidates}
    # A distribution license file may include bundled third-party licenses.
    # Do not turn the first recognizable grant into a misleading package-wide
    # SPDX declaration when more than one distinct grant appears.
    return next(iter(expressions)) if len(expressions) == 1 else None


def _license_from_distribution_file(installed) -> list[dict] | None:
    """Use a recognized standard license only from an exact dist-info license file."""
    files = getattr(installed, 'files', None) or ()
    distribution_path = getattr(installed, '_path', None)
    if distribution_path is None:
        return None
    distribution_path = Path(distribution_path).resolve()
    candidates = []
    accepted_names = {'license', 'license.txt', 'license.md', 'copying', 'copying.md', 'mit-license'}
    for item in files:
        relative = Path(str(item))
        if (relative.is_absolute() or '..' in relative.parts or
                relative.name.casefold() not in accepted_names or
                not any(part.casefold().endswith('.dist-info') for part in relative.parts)):
            continue
        try:
            located = Path(installed.locate_file(item)).resolve()
            located.relative_to(distribution_path)
        except (OSError, ValueError, AttributeError):
            continue
        candidates.append(located)
    expressions = set()
    for path in candidates:
        try:
            text = path.read_text(encoding='utf-8', errors='replace')
        except (OSError, AttributeError):
            continue
        expression = _license_expression_from_text(text)
        if expression:
            expressions.add(expression)
    if len(expressions) == 1:
        return [{'expression': next(iter(expressions))}]
    if len(expressions) > 1:
        return None
    # PyGithub 1.59.0's dist-info includes the LGPL text but not the package's
    # grant clause. Its own source header carries the exact version expression.
    if ((installed.metadata.get('Name') or '').casefold() == 'pygithub' and
            installed.version == '1.59.0'):
        source = Path('github/Repository.py')
        if any(str(item) == str(source) for item in files):
            try:
                site_packages = Path(installed.locate_file('')).resolve()
                located = Path(installed.locate_file(source)).resolve()
                located.relative_to(site_packages)
                header = '\n'.join(located.read_text(
                    encoding='utf-8', errors='replace').splitlines()[:130])
            except (OSError, ValueError, AttributeError):
                return None
            expression = _license_expression_from_text(header)
            if expression == 'LGPL-3.0-or-later':
                return [{'expression': expression}]
    return None


def _license_declaration(name: str, version: str, lookup=distribution) -> list[dict] | None:
    try:
        installed = lookup(name)
    except PackageNotFoundError:
        return None
    # A PURL can be reconstructed from the SBOM component itself, but license
    # metadata may only be copied from the exact installed distribution version.
    if installed.version != version:
        return None
    metadata = installed.metadata
    expression = metadata.get('License-Expression')
    if expression:
        try:
            return [{'expression': canonicalize_license_expression(expression)}]
        except InvalidLicenseExpression as error:
            raise ValueError('invalid_declared_license_expression') from error
    declared_name = (metadata.get('License') or '').strip()
    if (declared_name and declared_name.casefold() not in {'unknown', 'none', 'n/a'} and
            '\n' not in declared_name and len(declared_name) <= 120):
        try:
            return [{'expression': canonicalize_license_expression(declared_name)}]
        except InvalidLicenseExpression:
            return [{'license': {'name': declared_name}}]
    return _license_from_distribution_file(installed)


def enrich(document: dict, distribution_lookup=distribution) -> dict:
    if not isinstance(document, dict) or document.get('bomFormat') != 'CycloneDX':
        raise ValueError('expected_cyclonedx_document')
    components = document.get('components')
    if not isinstance(components, list):
        raise ValueError('cyclonedx_components_missing')
    for component in components:
        if not isinstance(component, dict):
            raise ValueError('invalid_cyclonedx_component')
        name, version = component.get('name'), component.get('version')
        if not isinstance(name, str) or not name or not isinstance(version, str) or not version:
            raise ValueError('cyclonedx_component_identity_missing')
        expected = PackageURL(type='pypi', name=name, version=version).to_string()
        existing = component.get('purl')
        if existing and existing != expected:
            raise ValueError('cyclonedx_component_purl_mismatch')
        component['purl'] = expected
        if not component.get('licenses'):
            licenses = _license_declaration(name, version, distribution_lookup)
            if licenses:
                component['licenses'] = licenses
    return document


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('sbom', type=Path)
    args = parser.parse_args()
    document = json.loads(args.sbom.read_text())
    enriched = enrich(document)
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=args.sbom.parent,
                                         prefix=f'.{args.sbom.name}.', suffix='.tmp',
                                         delete=False) as temporary_file:
            temporary_path = Path(temporary_file.name)
            temporary_file.write(json.dumps(enriched, indent=2) + '\n')
            temporary_file.flush()
            os.fsync(temporary_file.fileno())
        if args.sbom.exists():
            os.chmod(temporary_path, args.sbom.stat().st_mode & 0o777)
        os.replace(temporary_path, args.sbom)
    except Exception:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
        raise
    license_count = sum(bool(component.get('licenses')) for component in enriched['components'])
    print(f"PURL-enriched CycloneDX components: {len(enriched['components'])}; "
          f"declared license metadata: {license_count}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
