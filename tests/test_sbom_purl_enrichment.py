import copy
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from packageurl import PackageURL

from scripts.enrich_cyclonedx_purls import enrich, main
from scripts.enrich_cyclonedx_purls import _license_expression_from_text


class SbomPurlEnrichmentTests(unittest.TestCase):
    def test_standard_license_text_recognition_is_narrow_and_spdx_named(self):
        cases = (
            ('Apache License Version 2.0, January 2004', 'Apache-2.0'),
            ('Apache License Version 2.0. Include notices with the work or in the '
             'documentation where third-party notices normally appear.', 'Apache-2.0'),
            ('The MIT License (MIT). Permission is hereby granted, free of charge, '
             'to any person obtaining a copy of this software and associated documentation '
             'files (the "Software"), to deal in the Software without restriction, '
             'including without limitation the rights to use, copy, modify, merge, publish, '
             'distribute, sublicense, and/or sell copies of the Software. The above copyright '
             'notice and this permission notice shall be included in all copies or substantial '
             'portions of the Software.', 'MIT'),
            ('Mozilla Public License Version 2.0', 'MPL-2.0'),
            ('This software is free under the terms of the GNU Lesser General Public License '
             'as published by the Free Software Foundation, either version 3 of the License, '
             'or (at your option) any later version.', 'LGPL-3.0-or-later'),
            ('Python Software Foundation License Version 2', 'PSF-2.0'),
            ('Permission to use, copy, modify, and/or distribute this software for any purpose '
             'with or without fee is hereby granted, provided that the above copyright notice '
             'and this permission notice appear in all copies.', 'ISC'),
            ('Redistribution and use in source and binary forms, with or without modification, '
             'are permitted provided that the following conditions are met. Neither the name '
             'of the copyright holder nor the names of its contributors may be used to endorse '
             'or promote products derived from this software without specific prior written '
             'permission.', 'BSD-3-Clause'),
            ('This project is licensed under the terms of the Modified BSD License '
             '(also known as New or Revised or 3-Clause BSD).', 'BSD-3-Clause'),
            ('Redistribution and use in source and binary forms, with or without modification, '
             'are permitted provided that the following conditions are met. Neither the name '
             'of the copyright holders, nor those of its contributors may be used to endorse '
             'or promote products derived from this software without specific prior written '
             'permission.', 'BSD-3-Clause'),
            ('Redistribution and use in source and binary forms, with or without modification, '
             'are permitted provided that the following conditions are met. 1. Redistributions '
             'of source code must retain the above copyright notice, this list of conditions '
             'and the following disclaimer. 2. Redistributions in binary form must reproduce '
             'the above copyright notice, this list of conditions and the following disclaimer '
             'in the documentation and/or other materials provided with the distribution.',
             'BSD-2-Clause'),
        )
        for text, expected in cases:
            with self.subTest(expected=expected):
                self.assertEqual(_license_expression_from_text(text), expected)
        self.assertIsNone(_license_expression_from_text('A custom license with no standard grant.'))
        bundled = (
            'BSD License. Redistribution and use in source and binary forms, with or without '
            'modification, are permitted provided that the following conditions are met. '
            'Neither the name of the copyright holder nor contributors may be used to endorse '
            'or promote products derived from this software without specific prior written '
            'permission. The distribution also includes bundled software under MIT and Zlib.')
        self.assertIsNone(_license_expression_from_text(bundled))
        bsd_then_third_party = (
            'BSD 3-Clause License. Redistribution and use in source and binary forms, '
            'with or without modification, are permitted provided that the following '
            'conditions are met. Neither the name of the copyright holder nor the names '
            'of its contributors may be used to endorse or promote products derived from '
            'this software without specific prior written permission. Apache License '
            'Version 2.0, January 2004.')
        self.assertIsNone(_license_expression_from_text(bsd_then_third_party))
        commented_bsd_two_clause = (
            '# BSD License\n# Redistribution and use in source and binary forms, with or without '
            'modification, are permitted provided that the following conditions are met. '
            '# 1. Redistributions of source code must retain the above copyright notice, '
            'this list of conditions and the following disclaimer.\n# 2. Redistributions in binary '
            'form must reproduce the above copyright notice, this list of conditions and the '
            'following disclaimer in the documentation and/or other materials provided with '
            'the distribution.')
        self.assertEqual(_license_expression_from_text(commented_bsd_two_clause), 'BSD-2-Clause')

    def test_pygithub_license_uses_exact_version_package_source_grant(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            dist_info = Path('PyGithub-1.59.0.dist-info')
            source = Path('github/Repository.py')
            (root / dist_info).mkdir()
            (root / source).parent.mkdir()
            (root / dist_info / 'COPYING.LESSER').write_text(
                'GNU LESSER GENERAL PUBLIC LICENSE Version 3, 29 June 2007')
            (root / source).write_text(
                '# PyGithub is free software under the terms of the GNU Lesser General Public '
                'License as published by the Free Software Foundation, either version 3 of the '
                'License, or (at your option) any later version.')
            installed = SimpleNamespace(
                version='1.59.0', metadata={'Name': 'PyGithub', 'License': 'UNKNOWN'},
                files=[dist_info / 'COPYING.LESSER', source], _path=root / dist_info,
                locate_file=lambda item: root / item)
            document = {'bomFormat': 'CycloneDX', 'components': [
                {'name': 'PyGithub', 'version': '1.59.0'}]}
            self.assertEqual(enrich(document, lambda _name: installed)['components'][0]['licenses'],
                             [{'expression': 'LGPL-3.0-or-later'}])
            other_version = {'bomFormat': 'CycloneDX', 'components': [
                {'name': 'PyGithub', 'version': '1.59.1'}]}
            self.assertNotIn('licenses', enrich(other_version, lambda _name: installed)['components'][0])

            (root / source).write_text(
                '# Licensed under the GNU Lesser General Public License Version 3 only.')
            self.assertIsNone(_license_expression_from_text((root / source).read_text()))

    def test_license_file_fallback_requires_exact_installed_version_and_dist_info_path(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            relative = Path('example-1.0.dist-info/LICENSE')
            license_path = root / relative
            license_path.parent.mkdir()
            license_path.write_text(
                'MIT License. Permission is hereby granted, free of charge, to any person '
                'obtaining a copy. The above copyright notice and this permission notice '
                'shall be included in all copies or substantial portions of the Software.')
            installed = SimpleNamespace(
                version='1.0', metadata={'License': 'UNKNOWN'}, files=[relative],
                _path=root / relative.parent,
                locate_file=lambda item: root / item)
            document = {'bomFormat': 'CycloneDX', 'components': [
                {'name': 'example', 'version': '1.0'}]}
            self.assertEqual(enrich(document, lambda _name: installed)['components'][0]['licenses'],
                             [{'expression': 'MIT'}])

            wrong_version = {'bomFormat': 'CycloneDX', 'components': [
                {'name': 'example', 'version': '1.1'}]}
            self.assertNotIn('licenses', enrich(wrong_version, lambda _name: installed)['components'][0])

            outside_dist_info = {'bomFormat': 'CycloneDX', 'components': [
                {'name': 'example', 'version': '1.0'}]}
            installed.files = [Path('example/LICENSE')]
            self.assertNotIn('licenses', enrich(outside_dist_info, lambda _name: installed)['components'][0])

    def test_license_file_fallback_fails_closed_on_distinct_grants(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            dist_info = Path('example-1.0.dist-info')
            (root / dist_info).mkdir()
            mit = dist_info / 'LICENSE'
            apache = dist_info / 'COPYING'
            (root / mit).write_text(
                'MIT License. Permission is hereby granted, free of charge, to any person '
                'obtaining a copy. The above copyright notice and this permission notice '
                'shall be included in all copies or substantial portions of the Software.')
            (root / apache).write_text('Apache License Version 2.0, January 2004')
            installed = SimpleNamespace(
                version='1.0', metadata={'Name': 'example', 'License': 'UNKNOWN'},
                files=[mit, apache], _path=root / dist_info,
                locate_file=lambda item: root / item)
            document = {'bomFormat': 'CycloneDX', 'components': [
                {'name': 'example', 'version': '1.0'}]}
            result = enrich(document, lambda _name: installed)
        self.assertNotIn('licenses', result['components'][0])

    def test_checked_in_sbom_has_valid_pypi_identity_for_every_component(self):
        path = Path(__file__).resolve().parents[1] / 'SBOM.cdx.json'
        document = json.loads(path.read_text())
        self.assertTrue(document['components'])
        for component in document['components']:
            with self.subTest(component=component.get('name')):
                identity = PackageURL.from_string(component['purl'])
                self.assertEqual(identity.type, 'pypi')
                self.assertEqual(identity.version, component['version'])

    def test_components_receive_canonical_pypi_purls(self):
        document = {'bomFormat': 'CycloneDX', 'components': [
            {'name': 'My_Package', 'version': '1.2.3'},
            {'name': 'uvicorn', 'version': '0.34.2', 'purl': 'pkg:pypi/uvicorn@0.34.2'},
        ]}
        result = enrich(copy.deepcopy(document))
        self.assertEqual(result['components'][0]['purl'], 'pkg:pypi/my-package@1.2.3')
        self.assertEqual(result['components'][1]['purl'], 'pkg:pypi/uvicorn@0.34.2')

    def test_declared_license_expression_and_name_are_added_without_guessing(self):
        metadata = {
            'mit-package': {'License-Expression': 'MIT OR Apache-2.0'},
            'named-license': {'License': 'Custom License Name'},
            'missing-license': {'License': 'UNKNOWN'},
        }

        def lookup(name):
            return SimpleNamespace(metadata=metadata[name], version='1.0')

        document = {'bomFormat': 'CycloneDX', 'components': [
            {'name': name, 'version': '1.0'} for name in metadata
        ]}
        result = enrich(document, lookup)
        licenses = [component.get('licenses') for component in result['components']]
        self.assertEqual(licenses[0], [{'expression': 'MIT OR Apache-2.0'}])
        self.assertEqual(licenses[1], [{'license': {'name': 'Custom License Name'}}])
        self.assertIsNone(licenses[2])

    def test_license_is_not_copied_from_a_different_installed_version(self):
        document = {'bomFormat': 'CycloneDX', 'components': [
            {'name': 'example', 'version': '1.0'}]}
        result = enrich(document, lambda _name: SimpleNamespace(
            version='2.0', metadata={'License-Expression': 'MIT'}))
        self.assertEqual(result['components'][0]['purl'], 'pkg:pypi/example@1.0')
        self.assertNotIn('licenses', result['components'][0])

    def test_conflicting_identity_and_invalid_documents_fail_closed(self):
        with self.assertRaisesRegex(ValueError, 'purl_mismatch'):
            enrich({'bomFormat': 'CycloneDX', 'components': [
                {'name': 'uvicorn', 'version': '0.34.2', 'purl': 'pkg:npm/uvicorn@0.34.2'}]})
        with self.assertRaisesRegex(ValueError, 'identity_missing'):
            enrich({'bomFormat': 'CycloneDX', 'components': [{'name': 'uvicorn'}]})

    def test_cli_updates_sbom_without_changing_package_identity(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'sbom.json'
            original = {'bomFormat': 'CycloneDX', 'components': [
                {'name': 'fastapi', 'version': '0.115.12'}]}
            path.write_text(json.dumps(original))
            with patch('sys.argv', ['enrich_cyclonedx_purls.py', str(path)]):
                self.assertEqual(main(), 0)
            result = json.loads(path.read_text())
        self.assertEqual(result['components'][0]['purl'],
                         PackageURL(type='pypi', name='fastapi', version='0.115.12').to_string())

    def test_cli_replace_failure_preserves_original_sbom_and_removes_temporary_file(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / 'sbom.json'
            original = {'bomFormat': 'CycloneDX', 'components': [
                {'name': 'fastapi', 'version': '0.115.12'}]}
            original_bytes = (json.dumps(original) + '\n').encode()
            path.write_bytes(original_bytes)
            with patch('sys.argv', ['enrich_cyclonedx_purls.py', str(path)]), \
                    patch('scripts.enrich_cyclonedx_purls.os.replace',
                          side_effect=OSError('synthetic replace failure')):
                with self.assertRaisesRegex(OSError, 'synthetic replace failure'):
                    main()
            self.assertEqual(path.read_bytes(), original_bytes)
            self.assertEqual(list(Path(temporary).glob('.sbom.json.*.tmp')), [])


if __name__ == '__main__':
    unittest.main()
