//! Objects: a dnode names its data blocks through up to 6 levels of pointers.

use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use super::bad;
use super::pool::{Block, BlockPtr, Pool, BLKPTR};

const DNODE: usize = 512;
const SPILL_FLAG: u8 = 4;

#[derive(Clone)]
pub(super) struct Dnode {
    /// The dnode with any extra slots it takes.
    raw: Block,
    pub kind: u8,
    levels: u8,
    indirect_shift: u32,
    pub block_size: u64,
    last_block: u64,
}

impl Dnode {
    fn parse(raw: Block) -> Result<Self, FilesystemError> {
        let d = &raw.data;
        let (kind, shift, levels, pointers) = (d[0], u32::from(d[1]), d[2], d[3]);
        let node = Self {
            kind,
            levels,
            indirect_shift: shift,
            block_size: u64::from(raw.u16(8)) * 512,
            last_block: raw.u64(16),
            raw: raw.clone(),
        };
        let bonus_end = node.bonus_at() + node.bonus_len();
        let sane = (1..=3).contains(&pointers)
            && (1..=7).contains(&levels)
            && (10..=17).contains(&shift)
            && node.block_size > 0
            && bonus_end <= d.len();
        if !sane {
            return Err(bad("an object is free or damaged"));
        }
        Ok(node)
    }

    fn bonus_at(&self) -> usize {
        64 + usize::from(self.raw.data[3]) * BLKPTR
    }

    fn bonus_len(&self) -> usize {
        usize::from(self.raw.u16(10))
    }

    pub fn bonus_kind(&self) -> u8 {
        self.raw.data[4]
    }

    pub fn bonus(&self) -> Block {
        self.raw.part(self.bonus_at(), self.bonus_len())
    }

    /// The block of attributes that did not fit in the dnode.
    pub fn spill<R: Read + Seek>(
        &self,
        pool: &mut Pool<R>,
    ) -> Result<Option<Block>, FilesystemError> {
        if self.raw.data[7] & SPILL_FLAG == 0 {
            return Ok(None);
        }
        let ptr = BlockPtr::read(&self.raw, self.raw.data.len() - BLKPTR);
        if ptr.is_hole() {
            return Ok(None);
        }
        pool.read(&ptr).map(Some)
    }

    pub fn blocks(&self) -> u64 {
        self.last_block.saturating_add(1)
    }

    /// The pointer to data block `number`, or `None` when the block was never written.
    fn pointer<R: Read + Seek>(
        &self,
        pool: &mut Pool<R>,
        number: u64,
    ) -> Result<Option<BlockPtr>, FilesystemError> {
        if number > self.last_block {
            return Ok(None);
        }
        // Each pointer in an indirect block is 128 bytes.
        let bits = self.indirect_shift - 7;
        let mut level = u32::from(self.levels) - 1;
        let top = number.checked_shr(bits * level).unwrap_or(0);
        if top >= u64::from(self.raw.data[3]) {
            return Err(bad("a block number is past what its object can hold"));
        }
        let mut ptr = BlockPtr::read(&self.raw, 64 + top as usize * BLKPTR);
        while !ptr.is_hole() {
            if ptr.level() != u64::from(level) {
                return Err(bad("a block pointer is at the wrong level"));
            }
            if level == 0 {
                return Ok(Some(ptr));
            }
            level -= 1;
            let slot = (number >> (bits * level)) & ((1 << bits) - 1);
            let block = pool.read(&ptr)?;
            let at = slot as usize * BLKPTR;
            if at + BLKPTR > block.data.len() {
                return Err(bad("an indirect block is too short"));
            }
            ptr = BlockPtr::read(&block, at);
        }
        Ok(None)
    }

    /// Data block `number`, or `None` for a hole.
    pub fn block_or_hole<R: Read + Seek>(
        &self,
        pool: &mut Pool<R>,
        number: u64,
    ) -> Result<Option<Block>, FilesystemError> {
        let ptr = self.pointer(pool, number)?;
        ptr.map(|p| pool.read(&p)).transpose()
    }

    pub fn block<R: Read + Seek>(
        &self,
        pool: &mut Pool<R>,
        number: u64,
    ) -> Result<Block, FilesystemError> {
        self.block_or_hole(pool, number)?
            .ok_or_else(|| bad("a metadata block is missing"))
    }
}

/// A set of objects: the pool's own, or one dataset's.
#[derive(Clone)]
pub(super) struct ObjectSet {
    nodes: Dnode,
    /// 1 the pool's metadata, 2 a filesystem, 3 a volume.
    pub kind: u64,
}

impl ObjectSet {
    pub fn open<R: Read + Seek>(
        pool: &mut Pool<R>,
        ptr: &BlockPtr,
    ) -> Result<Self, FilesystemError> {
        let block = pool.read(ptr)?;
        if block.data.len() < 1024 {
            return Err(bad("an object set is too short"));
        }
        Ok(Self {
            nodes: Dnode::parse(block.part(0, DNODE))?,
            kind: block.u64(704),
        })
    }

    /// Where in the image each copy of an object's own block is, for tests that damage it.
    #[cfg(test)]
    pub fn copies<R: Read + Seek>(&self, pool: &mut Pool<R>, number: u64) -> Vec<u64> {
        let block = number / (self.nodes.block_size / DNODE as u64);
        self.nodes.pointer(pool, block).unwrap().unwrap().copies()
    }

    pub fn object<R: Read + Seek>(
        &self,
        pool: &mut Pool<R>,
        number: u64,
    ) -> Result<Dnode, FilesystemError> {
        let per_block = self.nodes.block_size / DNODE as u64;
        let block = self.nodes.block(pool, number / per_block)?;
        let at = (number % per_block) as usize * DNODE;
        if at + DNODE > block.data.len() {
            return Err(bad("an object is outside its block"));
        }
        let slots = usize::from(block.data[at + 12]) + 1;
        let end = at + slots * DNODE;
        if block.data[at] == 0 || end > block.data.len() {
            return Err(bad(format!("object {number} is free or damaged")));
        }
        Dnode::parse(block.part(at, slots * DNODE))
    }
}
