"""
Hadoop/HDFS Connection Setup for Databricks
============================================
This module provides functions to set up Kerberos authentication and HDFS
connectivity from Databricks to an external Hadoop cluster.

Usage:
    from hadoop_connection import setup_kerberos_files, authenticate_kerberos, configure_spark_kerberos, get_hdfs_filesystem

    # 1. Setup keytab and krb5.conf files
    setup_kerberos_files(
        keytab_src="/Workspace/Users/user@example.com/hadoop_connection_test/hadoop_nifi_svc_1.keytab",
        krb5_conf_src="/Workspace/Users/user@example.com/hadoop_connection_test/krb5.conf"
    )

    # 2. Authenticate with Kerberos
    authenticate_kerberos(principal="hadoop_nifi_svc@WBI.NXP.COM")

    # 3. Configure Spark for Kerberos
    configure_spark_kerberos(spark)

    # 4. Get HDFS filesystem and list files
    fs = get_hdfs_filesystem(
        spark,
        namenode_hosts=[
            "nardc02hdpmd001.na-rdc02.nxp.com:8020",
            "nardc02hdpmd002.na-rdc02.nxp.com:8020"
        ],
        hdfs_path="/user/hive/warehouse/database.db/table/partition"
    )
"""

import os
import subprocess


# ============================================================================
# 1. File Setup Functions
# ============================================================================

def setup_kerberos_files(keytab_src, krb5_conf_src,
                         keytab_dest="/etc/security/keytabs/nifi.keytab",
                         krb5_conf_dest="/etc/krb5.conf"):
    """
    Copy Kerberos keytab and configuration files to system locations.

    Args:
        keytab_src: Source path to keytab file (e.g., in /Workspace/...)
        krb5_conf_src: Source path to krb5.conf file
        keytab_dest: Destination path for keytab (default: /etc/security/keytabs/nifi.keytab)
        krb5_conf_dest: Destination path for krb5.conf (default: /etc/krb5.conf)

    Returns:
        tuple: (keytab_dest, krb5_conf_dest)
    """
    print(f"Setting up Kerberos files...")

    # Create keytab directory with proper permissions
    keytab_dir = os.path.dirname(keytab_dest)
    subprocess.run(["install", "-d", "-m", "755", keytab_dir], check=True)

    # Copy keytab with restricted permissions (600 = owner read/write only)
    subprocess.run(["install", "-m", "600", keytab_src, keytab_dest], check=True)
    print(f"  Keytab installed: {keytab_dest}")

    # Copy krb5.conf with standard permissions (644 = world-readable)
    subprocess.run(["install", "-m", "644", krb5_conf_src, krb5_conf_dest], check=True)
    print(f"  Kerberos config installed: {krb5_conf_dest}")

    return keytab_dest, krb5_conf_dest


# ============================================================================
# 2. Kerberos Authentication
# ============================================================================

def authenticate_kerberos(principal,
                         keytab="/etc/security/keytabs/nifi.keytab",
                         krb5_conf="/etc/krb5.conf",
                         ccname="/tmp/krb5cc_0"):
    """
    Authenticate to Kerberos using kinit.

    Args:
        principal: Kerberos principal (e.g., "hadoop_nifi_svc@WBI.NXP.COM")
        keytab: Path to keytab file
        krb5_conf: Path to krb5.conf file
        ccname: Path to credential cache

    Returns:
        dict: Environment variables to use for Kerberos
    """
    print(f"Authenticating with Kerberos as {principal}...")

    # Set up environment
    env = os.environ.copy()
    env["KRB5_CONFIG"] = krb5_conf
    env["KRB5CCNAME"] = ccname

    # Run kinit
    result = subprocess.run(
        ["kinit", "-V", "-kt", keytab, principal],
        env=env,
        capture_output=True,
        text=True
    )

    if result.returncode != 0:
        raise RuntimeError(f"kinit failed: {result.stderr}")

    print(f"  {result.stdout.strip()}")

    # Verify with klist
    result = subprocess.run(
        ["klist", "-c", ccname],
        env=env,
        capture_output=True,
        text=True
    )

    if result.returncode == 0:
        print(f"  Ticket cache verified:")
        for line in result.stdout.strip().split('\n')[:5]:  # Show first 5 lines
            print(f"    {line}")

    # Set environment variables for current process
    os.environ["KRB5CCNAME"] = ccname

    return {"KRB5_CONFIG": krb5_conf, "KRB5CCNAME": ccname}


# ============================================================================
# 3. Spark/JVM Kerberos Configuration
# ============================================================================

def configure_spark_kerberos(spark, krb5_conf="/etc/krb5.conf", ccname="/tmp/krb5cc_0"):
    """
    Configure Spark's JVM to use Kerberos authentication.

    Args:
        spark: SparkSession object
        krb5_conf: Path to krb5.conf file
        ccname: Path to Kerberos credential cache

    Returns:
        tuple: (login_user, current_user) from Hadoop UserGroupInformation
    """
    print("Configuring Spark JVM for Kerberos...")

    jvm = spark._jvm
    sys = jvm.java.lang.System
    UGI = jvm.org.apache.hadoop.security.UserGroupInformation
    conf = spark._jsc.hadoopConfiguration()

    # Tell JVM where to find Kerberos config + active ticket cache
    sys.setProperty("java.security.krb5.conf", krb5_conf)
    sys.setProperty("javax.security.auth.useSubjectCredsOnly", "false")
    os.environ["KRB5CCNAME"] = ccname

    # Enable Hadoop Kerberos authentication
    conf.set("hadoop.security.authentication", "kerberos")
    conf.set("hadoop.security.authorization", "true")

    # Refresh and activate Kerberos inside the JVM
    jvm.sun.security.krb5.Config.getInstance().refresh()
    UGI.setConfiguration(conf)
    UGI.loginUserFromSubject(None)

    login_user = str(UGI.getLoginUser())
    current_user = str(UGI.getCurrentUser())

    print(f"  JVM Kerberos configured")
    print(f"  Login user: {login_user}")
    print(f"  Current user: {current_user}")

    return login_user, current_user


# ============================================================================
# 4. HDFS Filesystem Access
# ============================================================================

def get_hdfs_filesystem(spark, namenode_hosts, hdfs_path=None,
                       kerberos_principal="hdfs/_HOST@WBI.NXP.COM",
                       kerberos_pattern="hdfs/*@WBI.NXP.COM"):
    """
    Connect to HDFS filesystem with HA NameNode support.

    This function tries to connect to each NameNode in the list until it finds
    an ACTIVE one (non-STANDBY). It configures Kerberos authentication and
    returns a filesystem object that can be used to access HDFS.

    Args:
        spark: SparkSession object
        namenode_hosts: List of NameNode host:port strings (e.g., ["host1:8020", "host2:8020"])
        hdfs_path: Optional HDFS path to list as a test (e.g., "/user/hive/warehouse/...")
        kerberos_principal: HDFS Kerberos principal pattern
        kerberos_pattern: HDFS Kerberos principal pattern for authentication

    Returns:
        tuple: (filesystem_object, active_namenode_host_port) or (None, None) if all failed

    Example:
        fs, active_nn = get_hdfs_filesystem(
            spark,
            namenode_hosts=["nn1:8020", "nn2:8020"],
            hdfs_path="/user/hive/warehouse/db.db/table"
        )

        if fs:
            # Use filesystem to list files, etc.
            path = spark._jvm.org.apache.hadoop.fs.Path("/some/path")
            for status in fs.listStatus(path):
                print(status.getPath().toString())
    """
    print("Connecting to HDFS...")

    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    FS = jvm.org.apache.hadoop.fs.FileSystem
    Path = jvm.org.apache.hadoop.fs.Path
    URI = jvm.java.net.URI

    # Configure Kerberos for HDFS
    conf.set("dfs.namenode.kerberos.principal", kerberos_principal)
    conf.set("dfs.namenode.kerberos.principal.pattern", kerberos_pattern)
    conf.set("dfs.client.use.datanode.hostname", "true")
    conf.set("fs.hdfs.impl.disable.cache", "true")

    # Try each NameNode
    for host_port in namenode_hosts:
        try:
            print(f"  Trying NameNode {host_port}...")

            # Close any existing filesystem connections (ignore if none exist)
            FS.closeAll()

            # Connect to this NameNode
            fs = FS.newInstance(URI(f"hdfs://{host_port}"), conf)

            # Test connection by listing path (if provided)
            if hdfs_path:
                print(f"    Testing path: {hdfs_path}")
                for status in fs.listStatus(Path(hdfs_path)):
                    icon = "📁" if status.isDirectory() else "📄"
                    print(f"      {icon} {status.getPath().toString()}")

            print(f"  Successfully connected to ACTIVE NameNode: {host_port}")
            return fs, host_port

        except Exception as e:
            error_msg = str(e)
            if "StandbyException" in error_msg:
                print(f"    {host_port} is STANDBY, trying next NameNode...")
                continue
            else:
                print(f"    Error connecting to {host_port}: {error_msg}")
                raise  # Re-raise non-standby errors

    print("  Could not reach an ACTIVE NameNode from the provided list.")
    return None, None


def list_hdfs_path(fs, hdfs_path, spark):
    """
    List contents of an HDFS path using an existing filesystem object.

    Args:
        fs: Hadoop FileSystem object (from get_hdfs_filesystem)
        hdfs_path: HDFS path to list
        spark: SparkSession object

    Returns:
        list: List of file/directory paths as strings
    """
    Path = spark._jvm.org.apache.hadoop.fs.Path

    results = []
    for status in fs.listStatus(Path(hdfs_path)):
        path_str = status.getPath().toString()
        is_dir = status.isDirectory()
        results.append({
            "path": path_str,
            "is_directory": is_dir,
            "size": status.getLen() if not is_dir else None,
            "modification_time": status.getModificationTime()
        })

    return results


# ============================================================================
# 5. All-in-One Setup Function
# ============================================================================

def setup_hadoop_connection(spark,
                            keytab_src,
                            krb5_conf_src,
                            principal,
                            namenode_hosts,
                            test_hdfs_path=None):
    """
    Complete end-to-end setup: files, authentication, Spark config, and HDFS connection.

    Args:
        spark: SparkSession object
        keytab_src: Source path to keytab file
        krb5_conf_src: Source path to krb5.conf file
        principal: Kerberos principal (e.g., "user@REALM.COM")
        namenode_hosts: List of NameNode host:port strings
        test_hdfs_path: Optional HDFS path to test connection

    Returns:
        tuple: (filesystem, active_namenode, kerberos_env)

    Example:
        fs, nn, env = setup_hadoop_connection(
            spark=spark,
            keytab_src="/Workspace/Users/user@example.com/my.keytab",
            krb5_conf_src="/Workspace/Users/user@example.com/krb5.conf",
            principal="hadoop_svc@REALM.COM",
            namenode_hosts=["nn1:8020", "nn2:8020"],
            test_hdfs_path="/user/hive/warehouse"
        )
    """
    print("=" * 70)
    print("HADOOP CONNECTION SETUP")
    print("=" * 70)

    # Step 1: Setup files
    keytab_dest, krb5_conf_dest = setup_kerberos_files(keytab_src, krb5_conf_src)
    print()

    # Step 2: Authenticate with Kerberos
    krb_env = authenticate_kerberos(principal, keytab_dest, krb5_conf_dest)
    print()

    # Step 3: Configure Spark/JVM
    login_user, current_user = configure_spark_kerberos(spark, krb5_conf_dest)
    print()

    # Step 4: Connect to HDFS
    fs, active_nn = get_hdfs_filesystem(spark, namenode_hosts, test_hdfs_path)
    print()

    print("=" * 70)
    print("SETUP COMPLETE")
    print("=" * 70)

    return fs, active_nn, krb_env
