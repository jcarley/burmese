from django.apps import AppConfig


class BurmeseConfig(AppConfig):
    name = "burmese.contrib.django"
    label = "burmese"  # the default, "django", would clash with Django's own
    verbose_name = "Burmese"
    default_auto_field = "django.db.models.AutoField"
