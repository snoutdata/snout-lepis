"""Django's nested atomic blocks, as an app writes them: a SAVEPOINT straight after the BEGIN."""
import sys
from urllib.parse import urlparse

import django
from django.conf import settings

DSN, WHERE = urlparse(sys.argv[1]), sys.argv[2]
settings.configure(
    DATABASES={"default": {
        "ENGINE": "django.db.backends.postgresql", "NAME": DSN.path[1:], "USER": DSN.username,
        "PASSWORD": DSN.password, "HOST": DSN.hostname, "PORT": DSN.port,
    }},
    INSTALLED_APPS=[],
    DEFAULT_AUTO_FIELD="django.db.models.BigAutoField",
)
django.setup()
from django.db import Error, IntegrityError, connection, models, transaction  # noqa: E402


class Nested(models.Model):
    id = models.BigIntegerField(primary_key=True)

    class Meta:
        app_label = "check"
        db_table = "nested"


two = WHERE == "two-servers"
wrong = right = refused = 0


def check(name, does, want):
    """Rows as Postgres leaves them. With the rows on two servers it may be refused, and then nothing is written."""
    global wrong, right, refused
    Nested.objects.all().delete()
    said = None
    try:
        does()
    except Error as err:
        said = getattr(err.__cause__, "sqlstate", None) or str(err)
    connection.close()
    got = sorted(Nested.objects.values_list("id", flat=True))
    if (got, said) == (want, None):
        right += 1
    elif two and (got, said) == ([], "0A000"):
        right += 1
        refused += 1
    else:
        wrong += 1
        print(f"WRONG {WHERE} django {name}: rows {got} and {said!r}, not {want}", flush=True)


def nested():
    with transaction.atomic():
        with transaction.atomic():
            Nested.objects.create(id=1)


def inner_fails():
    with transaction.atomic():
        try:
            with transaction.atomic():
                Nested.objects.create(id=1)
                Nested(id=1).save(force_insert=True)
        except IntegrityError:
            pass
        Nested.objects.create(id=3)


def three_deep():
    with transaction.atomic():
        with transaction.atomic():
            with transaction.atomic():
                Nested.objects.create(id=1)
            Nested.objects.create(id=2)


def get_or_create():
    with transaction.atomic():
        Nested.objects.get_or_create(id=5)
        Nested.objects.get_or_create(id=5)
        Nested.objects.update_or_create(id=6)


def by_hand():
    with transaction.atomic():
        s = transaction.savepoint()
        Nested.objects.create(id=1)
        transaction.savepoint_rollback(s)
        s = transaction.savepoint()
        Nested.objects.create(id=2)
        transaction.savepoint_commit(s)


check("an atomic in an atomic", nested, [1])
check("an inner one that fails", inner_fails, [3])
check("three deep", three_deep, [1, 2])
check("get_or_create in an atomic", get_or_create, [5, 6])
check("savepoints by hand", by_hand, [2])
if refused == 5:
    wrong += 1
    print(f"WRONG {WHERE} django: every case was refused, so nothing was shown", flush=True)
print(f"{WHERE} django {django.__version__}: {right} right, {wrong} wrong, {refused} of them refused")
sys.exit(1 if wrong else 0)
