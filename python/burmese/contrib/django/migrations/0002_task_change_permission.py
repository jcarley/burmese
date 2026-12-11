from django.db import migrations


class Migration(migrations.Migration):

    dependencies = [
        ('burmese', '0001_initial'),
    ]

    operations = [
        migrations.AlterModelOptions(
            name='task',
            options={'default_permissions': ('view', 'change'), 'managed': False},
        ),
    ]
