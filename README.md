Travis-CI (master) [![Build Status](https://secure.travis-ci.org/vvakame/memvache.png?branch=master)](http://travis-ci.org/vvakame/memvache)

Travis-CI (develop) [![Build Status](https://secure.travis-ci.org/vvakame/memvache.png?branch=develop)](http://travis-ci.org/vvakame/memvache)


# Memvache #

Memvache is a reduce pricing library for GAE/J. licensed under Apache License 2.0.

## Compatibility

This release targets the App Engine Java SDK 5 API (`appengine-api-1.0-sdk` 5.2.1) and is not compatible with SDK 3.x. Cached datastore entities use versioned keys in the form `memvache:entity:v2:keystring` and raw protobuf byte values. Entries written by older Memvache releases are bypassed and refreshed without requiring a cache flush. App Engine's active namespace continues to provide tenant isolation.

---

## How to use ##

Please add this settings.

*web.xml*

	<filter>
		<filter-name>memvache</filter-name>
		<filter-class>net.vvakame.memvache.MemvacheFilter</filter-class>
	</filter>
	<filter-mapping>
		<filter-name>memvache</filter-name>
		<url-pattern>/*</url-pattern>
	</filter-mapping>

## Alghorithm ##

[For the Japanese](https://github.com/vvakame/memvache/wiki)

