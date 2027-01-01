"""Keeps files in folders for their area (AGENTS.md, "Where files go")."""
import subprocess
from pathlib import Path

# Add a file only if a tool or GitHub reads it at the top level, or it documents the whole project.
TOP_LEVEL = {
    '.dockerignore',
    '.editorconfig',
    '.env.example',
    '.gcloudignore',
    '.gitignore',
    'AGENTS.md',
    'CLOUD_SHELL_TUTORIAL.md',
    'CODE_OF_CONDUCT.md',
    'CONTRIBUTING.md',
    'Dockerfile',
    'LICENSE',
    'README.md',
    'SECURITY.md',
    'pytest.ini',
    'requirements-dev.txt',
    'requirements.txt',
    'run.py',
}


def test_no_new_file_at_the_top_level():
    files = subprocess.run(
        ['git', 'ls-files', '-z', '--cached', '--others', '--exclude-standard'],
        cwd=Path(__file__).resolve().parents[2], capture_output=True, text=True, check=True,
    ).stdout.split('\0')
    loose = [name for name in files if name and '/' not in name and name not in TOP_LEVEL]
    assert not loose, f'Put these in a folder for their area: {loose}'
