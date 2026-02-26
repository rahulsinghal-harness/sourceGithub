import sys

from airbyte_cdk.entrypoint import launch

from source_custom_github.source import CustomSourceGithub

try:
    from source_github.config_migrations import MigrateBranch, MigrateRepository
    _HAS_MIGRATIONS = True
except ImportError:
    _HAS_MIGRATIONS = False


def run():
    source = CustomSourceGithub()
    if _HAS_MIGRATIONS:
        MigrateRepository.migrate(sys.argv[1:], source)
        MigrateBranch.migrate(sys.argv[1:], source)
    launch(source, sys.argv[1:])


if __name__ == "__main__":
    run()
