import os
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml


class CiWorkflowContractTests(unittest.TestCase):
    def test_workflow_token_is_read_only_and_checkout_does_not_persist_credentials(self):
        path = Path(__file__).resolve().parents[1] / '.github/workflows/ci.yml'
        workflow = yaml.safe_load(path.read_text())
        self.assertEqual(workflow['permissions'], {'contents': 'read'})
        checkouts = [step for job in workflow['jobs'].values() for step in job['steps']
                     if step.get('uses', '').startswith('actions/checkout@')]
        self.assertGreater(len(checkouts), 0)
        self.assertTrue(all(step.get('with', {}).get('persist-credentials') is False
                            for step in checkouts))

    def test_ml_lifecycle_job_runs_candidate_quality_and_rollback_e2es(self):
        path = Path(__file__).resolve().parents[1] / '.github/workflows/ci.yml'
        workflow = yaml.safe_load(path.read_text())
        job = workflow['jobs']['ml-lifecycle']
        self.assertEqual(job['runs-on'], 'ubuntu-latest')
        self.assertEqual(job['timeout-minutes'], 15)
        steps = job['steps']
        install = next(step for step in steps if 'pip install -r requirements-ml.txt' in step.get('run', ''))
        self.assertEqual(install['run'], 'python -m pip install -r requirements-ml.txt')
        self.assertTrue(any(step.get('run') == 'python -m pip check' for step in steps))
        for name, command in (
                ('Synthetic candidate promotion and rollback',
                 'python -m scripts.e2e_forecast_rollback'),
                ('Candidate-only promotion quality gate',
                 'python -m scripts.e2e_forecast_retraining')):
            with self.subTest(name=name):
                step = next(item for item in steps if item.get('name') == name)
                self.assertEqual(step['run'], command)
                self.assertEqual(step['env']['MLFLOW_DISABLE_AGENT_HINT'], '1')

    def test_external_actions_are_pinned_to_verified_full_commit_shas(self):
        path = Path(__file__).resolve().parents[1] / '.github/workflows/ci.yml'
        workflow_text = path.read_text()
        workflow = yaml.safe_load(workflow_text)
        steps = workflow['jobs']['python']['steps']
        expected = {
            'actions/checkout': ('11bd71901bbe5b1630ceea73d27597364c9af683', 'v4.2.2'),
            'actions/setup-python': ('a26af69be951a213d495a4c3e4e4022e16d87065', 'v5.6.0'),
            'actions/upload-artifact': ('ea165f8d65b6e75b540449e92b4886f43607fa02', 'v4.6.2'),
        }
        uses = [step['uses'] for step in steps if 'uses' in step]
        self.assertEqual(len(uses), 4)
        for action, (commit, release) in expected.items():
            with self.subTest(action=action):
                matches = [reference for reference in uses if reference.startswith(action + '@')]
                self.assertEqual(len(matches), 1 if action != 'actions/upload-artifact' else 2)
                self.assertTrue(all(reference == f'{action}@{commit}' for reference in matches))
                self.assertIn(f'# {action} {release}\n', workflow_text)

    def test_test_and_compile_steps_run_after_security_audit_failure(self):
        path = Path(__file__).resolve().parents[1] / '.github/workflows/ci.yml'
        workflow = yaml.safe_load(path.read_text())
        steps = workflow['jobs']['python']['steps']
        install = next(step for step in steps if step.get('id') == 'install-requirements')
        self.assertIn('pip install -r requirements.txt', install['run'])
        security = next(step for step in steps if step.get('name') == 'Record dependency security audit')
        for manifest in ('requirements.txt', 'requirements-dbt.txt', 'requirements-ml.txt'):
            with self.subTest(manifest=manifest):
                self.assertIn(manifest, security['run'])
                self.assertIn(f'pip-audit-${{slug}}', security['run'])
        self.assertIn('pip-audit -r "$requirements"', security['run'])
        self.assertIn('--format cyclonedx-json -o "$sbom_file"', security['run'])
        self.assertIn('sbom_audit_status=$?', security['run'])
        self.assertIn('audit_failed=1', security['run'])
        self.assertIn('if [ -s "$sbom_file" ]; then', security['run'])
        self.assertIn('python scripts/enrich_cyclonedx_purls.py "$sbom_file"', security['run'])
        for name, artifact_path in (
                ('Upload pip-audit report', 'pip-audit-*.json'),
                ('Upload DataForge SBOM', 'SBOM-*.cdx.json')):
            with self.subTest(artifact=name):
                upload = next(step for step in steps if step.get('name') == name)
                self.assertIn('always()', upload['if'])
                self.assertIn(f"hashFiles('{artifact_path}') != ''", upload['if'])
                self.assertEqual(upload['with']['if-no-files-found'], 'error')
        compile_step = next(step for step in steps
                            if 'python -m compileall -q' in step.get('run', ''))
        compile_command = compile_step['run']
        for source in ('analytics_server.py', 'booking_feature_dataset.py',
                       'daily_forecast_features.py', 'retraining.py',
                       'train_forecast.py', 'train_fraud_model.py',
                       'scripts', 'data_exporters', 'data_loaders', 'infra',
                       'transformers', 'tests'):
            with self.subTest(source=source):
                self.assertIn(source, compile_command)

        for command in ('python -m unittest discover -s tests -v',
                        'python -m compileall -q'):
            step = next(step for step in steps
                        if command in step.get('run', ''))
            self.assertIn('always()', step['if'])
            self.assertIn("steps.install-requirements.outcome == 'success'", step['if'])

    def test_nonzero_sbom_scan_still_enriches_and_retains_every_manifest(self):
        path = Path(__file__).resolve().parents[1] / '.github/workflows/ci.yml'
        workflow = yaml.safe_load(path.read_text())
        body = next(step['run'] for step in workflow['jobs']['python']['steps']
                    if step.get('name') == 'Record dependency security audit')
        stubs = r'''
pip-audit() {
  local requirements="" format="" output=""
  while [ "$#" -gt 0 ]; do
    case "$1" in
      -r) requirements="$2"; shift 2 ;;
      --format) format="$2"; shift 2 ;;
      -o) output="$2"; shift 2 ;;
      *) shift ;;
    esac
  done
  printf '{"format":"%s","manifest":"%s"}\n' "$format" "$requirements" > "$output"
  if [ "$format" = json ] && [ "$requirements" = requirements-dbt.txt ]; then
    return 1
  fi
  if [ "$format" = cyclonedx-json ] && [ "$requirements" = requirements-ml.txt ]; then
    return 1
  fi
  return 0
}
python() {
  [ "$1" = scripts/enrich_cyclonedx_purls.py ] || return 90
  [ -s "$2" ] || return 91
  printf 'enriched\n' >> "$2"
}
'''
        with tempfile.TemporaryDirectory(prefix='dataforge-ci-contract-') as directory:
            summary = Path(directory) / 'summary'
            result = subprocess.run(
                ['/bin/bash', '-e', '-c', stubs + '\n' + body],
                cwd=directory,
                env={**os.environ, 'GITHUB_STEP_SUMMARY': str(summary)},
                capture_output=True, text=True, check=False,
            )
            artifacts = sorted(Path(directory).glob('SBOM-*.cdx.json'))
            reports = sorted(Path(directory).glob('pip-audit-*.json'))
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(len(artifacts), 3)
            self.assertEqual(len(reports), 3)
            self.assertIn('requirements-dbt.txt',
                          (Path(directory) / 'pip-audit-requirements-dbt.json').read_text())
            self.assertTrue(all('enriched\n' in item.read_text() for item in artifacts))
            self.assertEqual(summary.read_text().count('SBOM scan='), 3)
            self.assertIn('requirements-dbt.txt: audit=1;', summary.read_text())


if __name__ == '__main__':
    unittest.main()
