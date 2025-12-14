package com.energy

import java.io.FileInputStream
import java.security.{KeyStore, SecureRandom}
import javax.net.ssl.{KeyManagerFactory, SSLContext, TrustManagerFactory}

object SslUtils {
  def createSslContext(truststorePath: String, truststorePassword: String): javax.net.ssl.SSLContext = {
    val ts = KeyStore.getInstance("JKS")
    val in = new FileInputStream(truststorePath)
    try ts.load(in, truststorePassword.toCharArray)
    finally in.close()

    val tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    tmf.init(ts)

    val kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
    // if you don't have key material for client auth, init with null
    kmf.init(null.asInstanceOf[KeyStore], null)

    val sslContext = SSLContext.getInstance("TLS")
    sslContext.init(kmf.getKeyManagers, tmf.getTrustManagers, new SecureRandom())
    sslContext
  }
}
