"""User-facing archive failures; detailed diagnostics stay in a separate log."""
import json
import os
import subprocess
import sys
import traceback
from pathlib import Path


class ArchiveFailure(Exception):
    pass


class MissingOutput(FileNotFoundError):
    pass


class EmptyOutput(ValueError):
    pass


def explain(error):
    if isinstance(error, ArchiveFailure):
        return str(error)
    code = getattr(error, 'response', {}).get('Error', {}).get('Code', '')
    if isinstance(error, MissingOutput):
        name = Path(str(error).rstrip('/')).name
        message = (f'Archiving failed: expected output "{name}" is missing. '
                   'It was not available for archiving. The app may not have produced it, '
                   'or input staging may have failed. Retrying archiving alone may not help. '
                   'Contact the app maintainer or Brainlife support.')
    elif isinstance(error, EmptyOutput):
        message = ('Archiving failed: the selected output is empty. '
                   'Check that the app produced the expected files and that they are still available.')
    elif isinstance(error, PermissionError) or code in ('AccessDenied', '403', 'InvalidAccessKeyId', 'SignatureDoesNotMatch') or type(error).__name__ in ('NoCredentialsError', 'PartialCredentialsError'):
        message = ('Archiving failed: archive storage or source files could not be accessed. '
                   'Contact Brainlife support to check storage access.')
    elif isinstance(error, (TimeoutError, ConnectionError)) or type(error).__name__ in ('EndpointConnectionError', 'ConnectTimeoutError', 'ReadTimeoutError', 'ConnectionClosedError'):
        message = ('Archiving failed: the storage connection was interrupted or timed out. '
                   'The dataset has not been confirmed as archived. Retry archiving; '
                   'if it fails again, contact Brainlife support.')
    elif isinstance(error, subprocess.CalledProcessError):
        message = ('Archiving failed: the file transfer did not complete. '
                   'The dataset has not been confirmed as archived. Retry archiving; '
                   'if it fails again, contact Brainlife support.')
    elif str(error).startswith(('Archived object size mismatch:', 'Archive verification failed:')):
        message = ('Archiving failed: the copied files did not pass verification. '
                   'The dataset has not been confirmed as archived. Retry archiving; '
                   'if it fails again, contact Brainlife support.')
    else:
        message = ('Archiving failed unexpectedly. The dataset has not been confirmed as archived. '
                   'Contact Brainlife support.')
    task = os.environ.get('TASK_ID')
    if task:
        message += ' Task ID: ' + task + '.'
    return message


def save_details(kind, error, tb):
    try:
        with open('archive-debug.txt', 'a') as output:
            traceback.print_exception(kind, error, tb, file=output)
    except OSError:
        traceback.print_exception(kind, error, tb, file=sys.stderr)


def install_error_reporting():
    for name in ('archive-debug.txt', 'archive-error.json'):
        Path(name).unlink(missing_ok=True)
    def report(kind, error, tb):
        save_details(kind, error, tb)
        message = explain(error)
        try:
            Path('archive-error.json').write_text(json.dumps({'message': message}))
        except OSError:
            pass
        print(message + ' Technical details: archive-debug.txt.', file=sys.stderr, flush=True)
    sys.excepthook = report
