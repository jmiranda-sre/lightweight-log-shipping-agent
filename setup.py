"""Log Shipping Agent — setup / packaging."""

from setuptools import setup, find_packages

setup(
    name="log-shipping-agent",
    version="1.0.0",
    description="Low-impact log shipping agent for Linux — monitors, compresses, and ships rotated logs",
    author="Log Shipping Agent Team",
    license="MIT",
    packages=find_packages(),
    python_requires=">=3.10",
    install_requires=[
        "pyyaml>=6.0",
        "httpx>=0.27",
        "structlog>=24.1",
    ],
    extras_require={
        "dev": [
            "pytest>=8.0",
            "pytest-asyncio>=0.23",
            "pytest-timeout>=2.2",
            "pytest-cov>=5.0",
            "mypy>=1.8",
            "ruff>=0.4",
        ],
    },
    entry_points={
        "console_scripts": [
            "log-shipping-agent=src.agent:main",
        ],
    },
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: System Administrators",
        "License :: OSI Approved :: MIT License",
        "Operating System :: POSIX :: Linux",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
        "Topic :: System :: Logging",
        "Topic :: System :: Monitoring",
    ],
)
