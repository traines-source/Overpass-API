/** Copyright 2008, 2009, 2010, 2011, 2012, 2013, 2014, 2015, 2016, 2017, 2018 Roland Olbricht et al.
 *
 * This file is part of Overpass_API.
 *
 * Overpass_API is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * Overpass_API is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with Overpass_API.  If not, see <http://www.gnu.org/licenses/>.
 */

#ifndef DE__OSM3S___TEMPLATE_DB__TRANSACTION_H
#define DE__OSM3S___TEMPLATE_DB__TRANSACTION_H

#include "random_file.h"

#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <unistd.h>

#include <map>
#include <string>
#include <vector>


/* Keeps the readonly indexes of one database between the transactions of a process that serves
 * several requests (FastCGI).
 *
 * A cached index is reused only if its index file is still the file it has been read from. The
 * dispatcher replaces the index files by new files on every commit (copy_file() removes the old file),
 * and the cache keeps the file it has read open, so its inode cannot be reused by a new file. Hence
 * comparing the inode of the open file with the inode of the file name detects every commit.
 *
 * The dispatcher protects the blocks of the index version that is current when a reading process
 * registers, and it does not commit while a process is reading the indexes. A transaction therefore
 * must get all its indexes between request_read_and_idx() and read_idx_finished(), as the
 * Dispatcher_Stub does, to always work with the current version.
 */
class Index_Cache
{
  public:
    Index_Cache() {}
    ~Index_Cache() { clear(); }

    // Returns the cached index for fp if its file is still current, otherwise the result of create().
    template< typename Index, typename Create >
    Index* get(const File_Properties* fp, const std::string& file_name, Create create);

    void clear();

  private:
    Index_Cache(const Index_Cache&);
    Index_Cache& operator=(const Index_Cache&);

    struct Entry
    {
      void* index;
      void (*destroy)(void*);
      int fd; // -1 if the index file did not exist
    };
    std::map< std::pair< const File_Properties*, std::string >, Entry > entries;

    static bool is_current(const Entry& entry, const std::string& file_name);
    static void release(Entry& entry);
};


inline bool Index_Cache::is_current(const Entry& entry, const std::string& file_name)
{
  struct stat on_disk;
  if (stat(file_name.c_str(), &on_disk) != 0)
    return entry.fd < 0 && errno == ENOENT;
  if (entry.fd < 0)
    return false;
  struct stat cached;
  return fstat(entry.fd, &cached) == 0 && cached.st_dev == on_disk.st_dev && cached.st_ino == on_disk.st_ino;
}


inline void Index_Cache::release(Entry& entry)
{
  entry.destroy(entry.index);
  if (entry.fd >= 0)
    close(entry.fd);
}


template< typename Index, typename Create >
Index* Index_Cache::get(const File_Properties* fp, const std::string& file_name, Create create)
{
  auto key = std::make_pair(fp, file_name);
  auto it = entries.find(key);
  if (it != entries.end())
  {
    if (is_current(it->second, file_name))
      return (Index*)it->second.index;
    release(it->second);
    entries.erase(it);
  }

  // Open the file before reading the index to keep the inode of the version that is read
  int fd = open(file_name.c_str(), O_RDONLY | O_CLOEXEC);
  Index* index = 0;
  try
  {
    index = create();
  }
  catch (...)
  {
    if (fd >= 0)
      close(fd);
    throw;
  }
  if (!index)
  {
    if (fd >= 0)
      close(fd);
    return 0;
  }
  entries[key] = Entry{ index, [](void* ptr) { delete (Index*)ptr; }, fd };
  return index;
}


inline void Index_Cache::clear()
{
  for (auto& i : entries)
    release(i.second);
  entries.clear();
}


class Transaction
{
  public:
    Transaction() : id_(++instance_counter()) {}
    virtual ~Transaction() {}
    virtual File_Blocks_Index_Base* data_index(const File_Properties*) = 0;
    virtual Random_File_Index* random_index(const File_Properties*) = 0;
    virtual std::string get_db_dir() const = 0;

    // Unique for every transaction within the process. Allows to tag data derived from a transaction,
    // e.g. caches that must not be reused by a later request in a process serving several requests.
    uint64 id() const { return id_; }

  private:
    uint64 id_;
    static uint64& instance_counter()
    {
      static uint64 counter = 0;
      return counter;
    }
};


class Nonsynced_Transaction : public Transaction
{
  public:
    // If index_cache is given, the indexes are taken from and kept in the cache. Only readonly
    // transactions without shadow files use the cache.
    Nonsynced_Transaction(
        Access_Mode access_mode, bool use_shadow, const std::string& db_dir, const std::string& file_name_extension,
        Index_Cache* index_cache = 0);
    virtual ~Nonsynced_Transaction();

    File_Blocks_Index_Base* data_index(const File_Properties*);
    Random_File_Index* random_index(const File_Properties*);

    void flush();
    std::string get_db_dir() const { return db_dir; }

  private:
    std::map< const File_Properties*, File_Blocks_Index_Base* >
      data_files;
    std::map< const File_Properties*, Random_File_Index* >
      random_files;
    Access_Mode access_mode;
    bool use_shadow;
    std::string file_name_extension, db_dir;
    Index_Cache* index_cache;
};


inline Nonsynced_Transaction::Nonsynced_Transaction(
    Access_Mode access_mode_, bool use_shadow_,
    const std::string& db_dir_, const std::string& file_name_extension_, Index_Cache* index_cache_)
  : access_mode(access_mode_), use_shadow(use_shadow_),
    file_name_extension(file_name_extension_), db_dir(db_dir_),
    index_cache(access_mode_ == Access_Mode::readonly && !use_shadow_ ? index_cache_ : 0)
{
  signal(SIGTERM, sigterm);
  if (!db_dir.empty() && db_dir[db_dir.size()-1] != '/')
    db_dir += "/";
}


inline Nonsynced_Transaction::~Nonsynced_Transaction()
{
  flush();
}


inline void Nonsynced_Transaction::flush()
{
  // Indexes from the cache are owned by the cache
  if (!index_cache)
  {
    for (std::map< const File_Properties*, File_Blocks_Index_Base* >::iterator
        it = data_files.begin(); it != data_files.end(); ++it)
      delete it->second;
    for (std::map< const File_Properties*, Random_File_Index* >::iterator
        it = random_files.begin(); it != random_files.end(); ++it)
      delete it->second;
  }
  data_files.clear();
  random_files.clear();
}


inline File_Blocks_Index_Base* Nonsynced_Transaction::data_index
    (const File_Properties* fp)
{
  std::map< const File_Properties*, File_Blocks_Index_Base* >::iterator
      it = data_files.find(fp);
  if (it != data_files.end())
    return it->second;

  File_Blocks_Index_Base* data_index = 0;
  if (index_cache)
    data_index = index_cache->get< File_Blocks_Index_Base >(fp,
        db_dir + fp->get_file_name_trunk() + file_name_extension + fp->get_data_suffix() + fp->get_index_suffix(),
        [&]() { return fp->new_data_index(access_mode, use_shadow, db_dir, file_name_extension); });
  else
    data_index = fp->new_data_index(access_mode, use_shadow, db_dir, file_name_extension);
  if (data_index != 0)
    data_files[fp] = data_index;
  return data_index;
}


inline Random_File_Index* Nonsynced_Transaction::random_index(const File_Properties* fp)
{
  std::map< const File_Properties*, Random_File_Index* >::iterator
      it = random_files.find(fp);
  if (it != random_files.end())
    return it->second;

  if (index_cache)
    random_files[fp] = index_cache->get< Random_File_Index >(fp,
        db_dir + fp->get_file_name_trunk() + file_name_extension + fp->get_id_suffix() + fp->get_index_suffix(),
        [&]() { return new Random_File_Index(*fp, access_mode, use_shadow, db_dir, file_name_extension); });
  else
    random_files[fp] = new Random_File_Index(*fp, access_mode, use_shadow, db_dir, file_name_extension);
  return random_files[fp];
}


#endif
