from django.core.management.base import BaseCommand
from app.pipeline import main  # import your function

class Command(BaseCommand):
    def handle(self, *args, **options):
        main()