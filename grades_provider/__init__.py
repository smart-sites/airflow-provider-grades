"""Apache Airflow provider for Grades.com reviews."""

__version__ = "0.1.0"


def get_provider_info():
    """Metadata Airflow reads through the ``apache_airflow_provider`` entry point."""
    return {
        "package-name": "airflow-provider-grades",
        "name": "Grades.com",
        "description": (
            "Read a business's reviews from Google and other review sites, get review "
            "totals, wait for new reviews and send review requests with Grades.com."
        ),
        "connection-types": [
            {
                "connection-type": "grades",
                "hook-class-name": "grades_provider.hooks.grades.GradesHook",
            }
        ],
        "versions": [__version__],
    }
