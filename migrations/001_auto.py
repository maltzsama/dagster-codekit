"""Peewee migrations -- 001_auto.py.

Schema for the Option A (deploy-automation) architecture:

* ``codelocation`` -- registered code locations and their current image tag.
* ``deployment``   -- deployment history (image tag + commit) used for
  observability and rollback.
"""

from contextlib import suppress

import peewee as pw
from peewee_migrate import Migrator

with suppress(ImportError):
    pass


def migrate(migrator: Migrator, database: pw.Database, *, fake=False):
    """Write your migrations here."""

    @migrator.create_model
    class CodeLocation(pw.Model):
        id = pw.AutoField()
        name = pw.CharField(max_length=255, unique=True)
        description = pw.TextField(null=True)
        image = pw.CharField(max_length=255, null=True)
        created_at = pw.DateTimeField()
        updated_at = pw.DateTimeField()

        class Meta:
            table_name = "codelocation"

    @migrator.create_model
    class Deployment(pw.Model):
        id = pw.AutoField()
        location = pw.ForeignKeyField(
            column_name="location_id", field="id", model=migrator.orm["codelocation"]
        )
        image_tag = pw.CharField(max_length=255, null=True)
        commit_hash = pw.CharField(max_length=255, null=True)
        created_at = pw.DateTimeField()

        class Meta:
            table_name = "deployment"
            indexes = [(("location", "image_tag"), False)]


def rollback(migrator: Migrator, database: pw.Database, *, fake=False):
    """Write your rollback migrations here."""

    migrator.remove_model("deployment")

    migrator.remove_model("codelocation")
